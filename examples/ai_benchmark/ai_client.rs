//! Real OpenAI-compatible `/chat/completions` multi-turn tool-calling client wired strictly
//! to `ControlledMcpServer`.
//!
//! Security & reproducibility guarantees:
//! - Fails closed if API key is missing, empty, or contains control/non-ASCII bytes.
//! - Requires `https://` for non-loopback hosts, blocks embedded userinfo/query/fragment,
//!   rejects private/link-local/metadata/IETF-special IPs on remote hosts, verifies DNS for BOTH
//!   remote hosts AND `Host::Domain("localhost")` (every IP must be loopback), and pins via `resolve_to_addrs`.
//! - Disables redirects and ambient proxies, streams error bodies capped at 64 KiB, streams OK bodies
//!   capped at 8 MiB, scrubs secrets from ALL errors AND persisted transcript fields.

use crate::controlled_mcp::{ControlledMcpServer, McpToolTraceEntry};
use anyhow::{bail, ensure, Context, Result};
use chrono::NaiveDate;
use quant_agent::adapters::openai::{build_openai_system_prompt, validate_openai_base_url};
use quant_agent::adapters::CycleContext;
use quant_agent::dlp::redact_secrets;
use quant_agent::quantvibe_client::is_loopback_host;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use url::{Host, Url};

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
const CONNECT_TIMEOUT_SECS: u64 = 10;
pub const MAX_ALLOWED_TOOL_ROUNDS: usize = 32;
const MAX_TOOL_CALLS_PER_TURN: usize = 32;
pub const MIN_TIMEOUT_SECS: u64 = 5;
pub const MAX_TIMEOUT_SECS: u64 = 600;

#[derive(Clone)]
pub struct AiClientConfig {
    pub base_url: String,
    pub model: String,
    pub api_key: String,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub max_tool_rounds: usize,
    pub timeout_secs: u64,
}

impl std::fmt::Debug for AiClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AiClientConfig")
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field("api_key", &"[REDACTED]")
            .field("temperature", &self.temperature)
            .field("seed", &self.seed)
            .field("max_tool_rounds", &self.max_tool_rounds)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AiTurnRecord {
    pub round: usize,
    pub finish_reason: Option<String>,
    pub response_model: Option<String>,
    pub system_fingerprint: Option<String>,
    pub tool_calls_requested: usize,
    pub usage: Option<TurnUsage>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionInferenceOutput {
    pub as_of_session: String,
    pub requested_model: String,
    pub response_models: Vec<String>,
    pub system_fingerprints: Vec<String>,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub total_prompt_tokens: u64,
    pub total_completion_tokens: u64,
    pub rounds: Vec<AiTurnRecord>,
    pub mcp_trace: Vec<McpToolTraceEntry>,
    pub final_assistant_text: String,
}

pub fn validate_api_key(raw: &str) -> Result<String> {
    ensure!(
        !raw.bytes().any(|b| b <= 0x1f || b >= 0x7f),
        "AI API key cannot contain control or non-ASCII characters"
    );
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "AI API key is required (fail-closed)");
    ensure!(
        !trimmed.bytes().any(|b| b <= 0x20 || b >= 0x7f),
        "AI API key cannot contain whitespace or non-ASCII characters"
    );
    HeaderValue::from_str(&format!("Bearer {trimmed}"))
        .map_err(|_| anyhow::anyhow!("AI API key contains invalid HTTP header bytes"))?;
    Ok(trimmed.to_owned())
}

pub fn is_reasoning_model(model: &str) -> bool {
    let lower = model.trim().to_ascii_lowercase();
    let leaf = lower.rsplit('/').next().unwrap_or(lower.as_str());
    leaf.starts_with("o1")
        || leaf.starts_with("o3")
        || leaf.starts_with("o4")
        || leaf.starts_with("gpt-5")
        || leaf.starts_with("gpt-6")
}

fn is_disallowed_remote_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    let is_this_network = octets[0] == 0;
    let is_cgnat = octets[0] == 100 && (64..=127).contains(&octets[1]);
    let is_ietf_protocol = octets[0] == 192 && octets[1] == 0 && octets[2] == 0;
    let is_benchmark = octets[0] == 198 && matches!(octets[1], 18 | 19);
    let is_doc = (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113);
    let is_reserved = octets[0] >= 240;
    ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || is_this_network
        || is_cgnat
        || is_ietf_protocol
        || is_benchmark
        || is_doc
        || is_reserved
}

fn is_disallowed_remote_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_disallowed_remote_ipv4(mapped);
    }
    let segs = ip.segments();
    let is_global_unicast = (segs[0] & 0xe000) == 0x2000;
    let is_ietf_special = segs[0] == 0x2001 && (segs[1] & 0xfe00) == 0x0000;
    let is_doc = (segs[0] == 0x2001 && segs[1] == 0x0db8)
        || (segs[0] == 0x3fff && (segs[1] & 0xf000) == 0x0000);
    let is_6to4 = segs[0] == 0x2002;
    !is_global_unicast
        || is_ietf_special
        || is_doc
        || is_6to4
        || ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
}

fn is_disallowed_remote_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_remote_ipv4(v4),
        IpAddr::V6(v6) => is_disallowed_remote_ipv6(v6),
    }
}

pub fn validate_ai_client_params(
    model: &str,
    temperature: Option<f64>,
    max_tool_rounds: usize,
    timeout_secs: u64,
) -> Result<()> {
    ensure!(
        !model.trim().is_empty() && !model.chars().any(char::is_control),
        "model must be non-empty without control characters"
    );
    ensure!(
        (1..=MAX_ALLOWED_TOOL_ROUNDS).contains(&max_tool_rounds),
        "max_tool_rounds must be between 1 and {MAX_ALLOWED_TOOL_ROUNDS}"
    );
    ensure!(
        (MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&timeout_secs),
        "timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}"
    );
    if let Some(t) = temperature {
        ensure!(
            t.is_finite() && (0.0..=2.0).contains(&t),
            "temperature must be finite and within [0.0, 2.0]"
        );
    }
    Ok(())
}

const DNS_LOOKUP_TIMEOUT_SECS: u64 = 10;

async fn resolve_host_with_timeout(domain: &str, port: u16) -> Result<Vec<SocketAddr>> {
    let resolved: Vec<SocketAddr> = tokio::time::timeout(
        Duration::from_secs(DNS_LOOKUP_TIMEOUT_SECS),
        tokio::net::lookup_host((domain, port)),
    )
    .await
    .with_context(|| {
        format!("DNS lookup timed out for `{domain}` after {DNS_LOOKUP_TIMEOUT_SECS}s")
    })?
    .with_context(|| format!("DNS lookup failed for `{domain}`"))?
    .collect();
    ensure!(
        !resolved.is_empty(),
        "DNS lookup returned no addresses for `{domain}`"
    );
    Ok(resolved)
}

pub async fn build_hardened_openai_client(
    cfg: &AiClientConfig,
) -> Result<(reqwest::Client, String)> {
    validate_ai_client_params(
        &cfg.model,
        cfg.temperature,
        cfg.max_tool_rounds,
        cfg.timeout_secs,
    )?;
    let clean_key = validate_api_key(&cfg.api_key)?;
    let parsed: Url = validate_openai_base_url(&cfg.base_url)
        .map_err(|e| anyhow::anyhow!("invalid OpenAI base URL: {e}"))?;
    let is_loopback = is_loopback_host(&parsed);

    let mut headers = HeaderMap::new();
    let mut auth_val = HeaderValue::from_str(&format!("Bearer {clean_key}"))
        .map_err(|_| anyhow::anyhow!("invalid Authorization header"))?;
    auth_val.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth_val);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

    let timeout = Duration::from_secs(cfg.timeout_secs);
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
        .timeout(timeout)
        .default_headers(headers)
        .user_agent(concat!(
            "quant-agent-ai-benchmark/",
            env!("CARGO_PKG_VERSION")
        ));

    let port = parsed
        .port_or_known_default()
        .context("OpenAI base URL missing port")?;

    if is_loopback {
        // Also resolve & pin `Host::Domain("localhost")` so /etc/hosts or DNS overrides cannot
        // redirect plaintext HTTP `localhost` requests to a non-loopback or metadata IP.
        if let Host::Domain(domain) = parsed.host().context("OpenAI base URL missing host")? {
            let resolved = resolve_host_with_timeout(domain, port).await?;
            for addr in &resolved {
                ensure!(
                    addr.ip().is_loopback(),
                    "refusing non-loopback resolved IP for `{domain}`"
                );
            }
            builder = builder.resolve_to_addrs(domain, &resolved);
        }
    } else {
        ensure!(
            parsed.scheme() == "https",
            "non-loopback OpenAI base URL requires https://"
        );
        match parsed.host().context("OpenAI base URL missing host")? {
            Host::Domain(domain) => {
                let resolved = resolve_host_with_timeout(domain, port).await?;
                for addr in &resolved {
                    ensure!(
                        !is_disallowed_remote_ip(addr.ip()),
                        "refusing private/non-global resolved IP for remote OpenAI host `{domain}`"
                    );
                }
                builder = builder.resolve_to_addrs(domain, &resolved);
            }
            Host::Ipv4(ip) => {
                ensure!(
                    !is_disallowed_remote_ipv4(ip),
                    "refusing private/non-global IP `{ip}` for remote OpenAI host"
                );
            }
            Host::Ipv6(ip) => {
                ensure!(
                    !is_disallowed_remote_ipv6(ip),
                    "refusing private/non-global IP `{ip}` for remote OpenAI host"
                );
            }
        }
    }

    let client = builder
        .build()
        .context("failed building hardened OpenAI HTTP client")?;
    let endpoint = format!("{}/chat/completions", parsed.as_str().trim_end_matches('/'));
    Ok((client, endpoint))
}

pub fn scrub_text(raw: &str, api_key: &str) -> String {
    let mut s = redact_secrets(raw, &[api_key]);
    let trimmed = api_key.trim();
    if !trimmed.is_empty() {
        s = s.replace(trimmed, "[REDACTED]");
    }
    s
}

fn scrub_json_strings(node: &mut Value, api_key: &str) {
    match node {
        Value::String(s) => *s = scrub_text(s, api_key),
        Value::Array(items) => {
            for item in items.iter_mut() {
                scrub_json_strings(item, api_key);
            }
        }
        Value::Object(map) => {
            let old = std::mem::take(map);
            for (k, mut v) in old {
                scrub_json_strings(&mut v, api_key);
                map.insert(scrub_text(&k, api_key), v);
            }
        }
        _ => {}
    }
}

/// Builds the controlled historical MCP system prompt: starts from the canonical production
/// `build_openai_system_prompt` and appends the strict controlled-MCP isolation contract.
pub fn build_controlled_mcp_system_prompt(
    ctx: &CycleContext,
    as_of_session: NaiveDate,
    as_of_utc: &str,
    dataset_id: &str,
) -> String {
    let base = build_openai_system_prompt(ctx);
    let preamble = format!(
        "CONTROLLED HISTORICAL MCP BENCHMARK ISOLATION CONTRACT:\n\
         - Point-in-time clock: as_of_session={as_of_session}, as_of_utc={as_of_utc}, dataset_id={dataset_id}.\n\
         - You MUST obtain ALL market quotes, candlesticks, ground-truth packs, desk/tactical cards, options chains, and opportunities EXCLUSIVELY through the provided `quantvibe_*` MCP tool calls.\n\
         - You have ZERO web search, ZERO external HTTP access, and ZERO knowledge of dates after `{as_of_session}`.\n\
         - Every symbol you propose to trade MUST be queried via at least one `quantvibe_*` MCP tool during this session AND every numerical claim in `cited_metrics` MUST match the point-in-time `GroundTruthPack` within Dexter <= 1.0% tolerance, otherwise the order is deterministically rejected.\n\
         - After gathering the point-in-time facts via MCP tools, respond with ONLY the required decision JSON object."
    );
    format!("{base}\n\n---\n{preamble}")
}

/// Builds the strictly market-data-free initial user payload containing only portfolio state,
/// risk bounds, universe ticker list, and point-in-time clock — forcing the AI to invoke our
/// Controlled Historical MCP tools to retrieve external/market data.
pub fn build_controlled_mcp_user_payload(
    ctx: &CycleContext,
    as_of_session: NaiveDate,
    as_of_utc: &str,
) -> Value {
    json!({
        "run_id": ctx.run_id,
        "agent_id": ctx.agent_id,
        "as_of_session": as_of_session.to_string(),
        "as_of_utc": as_of_utc,
        "benchmark_symbol": ctx.benchmark_symbol,
        "universe": ctx.symbols,
        "risk_policy": ctx.risk_policy,
        "market_session": ctx.market_session,
        "account": ctx.account,
        "effective_available_buy_funds": ctx.effective_buy_funds_summary(),
        "open_orders": ctx.open_orders,
        "instruction": "Call the controlled `quantvibe_*` MCP tools to inspect point-in-time market data as of `as_of_session`, then return the final structured decision JSON."
    })
}

/// Runs a real multi-turn OpenAI-compatible `/chat/completions` inference loop for one causal
/// session, routing every `tool_call` exclusively through `ControlledMcpServer`.
pub async fn run_session_inference(
    client: &reqwest::Client,
    endpoint: &str,
    cfg: &AiClientConfig,
    prompt_ctx: &CycleContext,
    mcp: &ControlledMcpServer,
    as_of_utc: &str,
) -> Result<SessionInferenceOutput> {
    let as_of_session = mcp.as_of_session();
    let system_prompt = build_controlled_mcp_system_prompt(
        prompt_ctx,
        as_of_session,
        as_of_utc,
        &mcp.dataset().manifest.dataset_id,
    );
    let user_payload = build_controlled_mcp_user_payload(prompt_ctx, as_of_session, as_of_utc);
    let tools = mcp.openai_tools_schema();

    let mut messages: Vec<Value> = vec![
        json!({ "role": "system", "content": system_prompt }),
        json!({ "role": "user", "content": serde_json::to_string(&user_payload)? }),
    ];

    let effective_temperature = if is_reasoning_model(&cfg.model) {
        None
    } else {
        cfg.temperature
    };

    let mut rounds = Vec::new();
    let mut response_models = Vec::new();
    let mut system_fingerprints = Vec::new();
    let mut total_prompt_tokens: u64 = 0;
    let mut total_completion_tokens: u64 = 0;
    let mut final_assistant_text: Option<String> = None;

    for round in 1..=cfg.max_tool_rounds {
        let mut body = json!({
            "model": cfg.model,
            "messages": messages,
            "tools": tools,
            "tool_choice": "auto",
        });
        if let Some(temp) = effective_temperature {
            body["temperature"] = json!(temp);
        }
        if let Some(seed) = cfg.seed {
            body["seed"] = json!(seed);
        }

        let resp = client
            .post(endpoint)
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "OpenAI transport error: {}",
                    scrub_text(&e.without_url().to_string(), &cfg.api_key)
                )
            })?;
        let status = resp.status();
        if !status.is_success() {
            let err_preview =
                read_bounded_error_preview(resp, MAX_ERROR_BODY_BYTES, &cfg.api_key).await;
            bail!("OpenAI HTTP {status}: {err_preview}");
        }
        let bytes = read_bounded_response(resp, MAX_RESPONSE_BYTES, &cfg.api_key).await?;

        let doc: Value = serde_json::from_slice(&bytes)
            .context("invalid JSON response from OpenAI /chat/completions")?;
        let response_model = doc
            .get("model")
            .and_then(Value::as_str)
            .map(|s| scrub_text(s, &cfg.api_key));
        if let Some(ref m) = response_model {
            if !response_models.contains(m) {
                response_models.push(m.clone());
            }
        }
        let system_fingerprint = doc
            .get("system_fingerprint")
            .and_then(Value::as_str)
            .map(|s| scrub_text(s, &cfg.api_key));
        if let Some(ref fp) = system_fingerprint {
            if !system_fingerprints.contains(fp) {
                system_fingerprints.push(fp.clone());
            }
        }
        let usage = doc.get("usage").and_then(|u| {
            let p = u.get("prompt_tokens").and_then(Value::as_u64)?;
            let c = u.get("completion_tokens").and_then(Value::as_u64)?;
            let t = u
                .get("total_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(p.saturating_add(c));
            Some(TurnUsage {
                prompt_tokens: p,
                completion_tokens: c,
                total_tokens: t,
            })
        });
        if let Some(ref u) = usage {
            total_prompt_tokens = total_prompt_tokens.saturating_add(u.prompt_tokens);
            total_completion_tokens = total_completion_tokens.saturating_add(u.completion_tokens);
        }

        let choice = doc
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|c| c.first())
            .context("OpenAI response missing choices[0]")?;
        let finish_reason = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .map(|s| scrub_text(s, &cfg.api_key));
        let msg = choice
            .get("message")
            .context("OpenAI response missing choices[0].message")?;
        let tool_calls = msg
            .get("tool_calls")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        rounds.push(AiTurnRecord {
            round,
            finish_reason: finish_reason.clone(),
            response_model,
            system_fingerprint,
            tool_calls_requested: tool_calls.len(),
            usage,
        });

        if tool_calls.is_empty() {
            let content = scrub_text(
                msg.get("content")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
                &cfg.api_key,
            );
            ensure!(
                !content.is_empty(),
                "AI returned empty assistant content with no tool calls on round {round}"
            );
            final_assistant_text = Some(content);
            break;
        }

        ensure!(
            tool_calls.len() <= MAX_TOOL_CALLS_PER_TURN,
            "AI requested {} tool calls in round {round}, exceeding cap {MAX_TOOL_CALLS_PER_TURN}",
            tool_calls.len()
        );
        messages.push(msg.clone());

        for tc in tool_calls {
            let call_id = tc
                .get("id")
                .and_then(Value::as_str)
                .context("OpenAI tool_call missing id")?;
            let func = tc
                .get("function")
                .context("OpenAI tool_call missing function")?;
            let raw_name = func
                .get("name")
                .and_then(Value::as_str)
                .context("OpenAI tool_call missing function.name")?;
            let name = scrub_text(raw_name, &cfg.api_key);
            let raw_args = func
                .get("arguments")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let normalized_args_str = if raw_args.is_empty() { "{}" } else { raw_args };
            let mut parsed_args: Value = match serde_json::from_str(normalized_args_str) {
                Ok(v) => v,
                Err(e) => {
                    let err_text = json!({
                        "error": scrub_text(&format!("invalid tool arguments JSON: {e}"), &cfg.api_key),
                        "tool": name,
                    })
                    .to_string();
                    messages.push(json!({
                        "role": "tool",
                        "tool_call_id": call_id,
                        "content": err_text,
                    }));
                    continue;
                }
            };
            scrub_json_strings(&mut parsed_args, &cfg.api_key);
            let dispatched = mcp.dispatch_tool_call(&name, parsed_args);
            messages.push(json!({
                "role": "tool",
                "tool_call_id": call_id,
                "content": scrub_text(&dispatched.content_text, &cfg.api_key),
            }));
        }
    }

    let final_text = final_assistant_text.with_context(|| {
        format!(
            "AI exhausted max_tool_rounds ({}) without emitting a final decision JSON on `{as_of_session}`",
            cfg.max_tool_rounds
        )
    })?;

    Ok(SessionInferenceOutput {
        as_of_session: as_of_session.to_string(),
        requested_model: cfg.model.clone(),
        response_models,
        system_fingerprints,
        temperature: effective_temperature,
        seed: cfg.seed,
        total_prompt_tokens,
        total_completion_tokens,
        rounds,
        mcp_trace: mcp.snapshot_trace(),
        final_assistant_text: final_text,
    })
}

async fn read_bounded_error_preview(
    mut resp: reqwest::Response,
    max_bytes: usize,
    api_key: &str,
) -> String {
    let mut out = Vec::new();
    let mut truncated = false;
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = max_bytes.saturating_sub(out.len());
                if chunk.len() > remaining {
                    out.extend_from_slice(&chunk[..remaining]);
                    truncated = true;
                    break;
                }
                out.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(e) => {
                let msg = scrub_text(&e.without_url().to_string(), api_key);
                return format!("<error reading response body: {msg}>");
            }
        }
    }
    const MAX_PREVIEW_BYTES: usize = 1024;
    let mut preview = scrub_text(&String::from_utf8_lossy(&out), api_key);
    if preview.len() > MAX_PREVIEW_BYTES {
        let mut cut = MAX_PREVIEW_BYTES;
        while cut > 0 && !preview.is_char_boundary(cut) {
            cut -= 1;
        }
        preview.truncate(cut);
        truncated = true;
    }
    if truncated {
        preview.push_str(" ... [truncated]");
    }
    preview
}

async fn read_bounded_response(
    mut resp: reqwest::Response,
    max_bytes: usize,
    api_key: &str,
) -> Result<Vec<u8>> {
    if let Some(len) = resp.content_length() {
        ensure!(
            len <= max_bytes as u64,
            "OpenAI response content-length ({len}) exceeded {max_bytes} byte limit"
        );
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| {
        anyhow::anyhow!(
            "failed streaming OpenAI response body: {}",
            scrub_text(&e.without_url().to_string(), api_key)
        )
    })? {
        ensure!(
            out.len().saturating_add(chunk.len()) <= max_bytes,
            "OpenAI response exceeded {max_bytes} byte limit"
        );
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}
