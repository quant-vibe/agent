//! NAT-Safe Outbound Long-Poll Federated Deep Stock Analysis Worker (`deep_analysis_worker.rs`).
//!
//! Runs as an optional background Tokio task alongside `quant-agent daemon` when
//! `api_base_url`, `agent_id`, and a QuantVibe Bearer token (`QUANTVIBE_API_KEY`) are configured
//! (opt-out via `QUANT_ANALYSIS_WORKER_ENABLED=false`).
//!
//! Security & Integrity Invariants:
//! - Strictly outbound HTTPS (or loopback in tests) long-polling: requires ZERO inbound ports.
//! - Verifies local domain-separated length-prefixed SHA-256 (`qv-prompt-v2\0` + u64 BE lengths)
//!   over `(prompt_version, system_prompt, user_prompt, evidence_pack_json)` in constant time
//!   against `task.prompt_sha256` and rejects expired envelopes BEFORE calling any local LLM adapter.
//! - Passes the immutable server-issued `system_prompt` and `user_prompt` verbatim to the local
//!   adapter without injecting secrets or broker credentials.
//! - Streams progress chunks (`<= 4 KiB` each) via `POST .../stream` and posts the completed
//!   analysis + strictly monotonic trajectory via `POST .../complete`, both gated by local DLP.

use crate::adapters::agent_swarm::{
    AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness, SwarmIsolationPolicy,
};
use crate::adapters::openai::{is_reasoning_model, validate_openai_base_url};
use crate::adapters::openai_sdk::{
    execute_chat_completion_via_sdk, validate_api_key_header, SdkCallError,
};
use crate::cli::{Cli, Commands};
use crate::config::{load_effective_config, AdapterKind, AgentConfig};
use crate::dexter::relative_error_pct;
use crate::dlp::{scan_text, DlpScanMode};
use crate::quantvibe_client::{
    AnalysisCompleteRequest, AnalysisCompleteResponse, AnalysisStreamChunkRequest,
    AnalysisTaskEnvelope, AnalysisTrajectory, AnalysisTrajectoryStep, QuantVibeClient,
    QuantVibeClientError,
};
use crate::secrets::{resolve_secret_or_env, SecretKeyName};
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, watch};

pub const DEFAULT_LONG_POLL_WAIT_SECS: u64 = 25;
const STREAM_CHUNK_MAX_BYTES: usize = 4 * 1024;
const STREAM_DLP_OVERLAP_BYTES: usize = 256;
const MAX_BACKOFF_SECS: u64 = 30;
const PROMPT_SHA256_DOMAIN_V2: &[u8] = b"qv-prompt-v2\0";
const GROUNDING_MAX_REL_ERROR_PCT: f64 = 1.0;
const GROUNDING_ABS_FLOOR: f64 = 0.01;

/// Compute lowercase hex `SHA-256` with domain-separated `u64` big-endian length-prefixed framing
/// (`b"qv-prompt-v2\0"` followed by `len_be64 || bytes` for `prompt_version`, `system_prompt`,
/// `user_prompt`, `evidence_pack_json`).
pub fn compute_prompt_sha256(
    prompt_version: &str,
    system_prompt: &str,
    user_prompt: &str,
    evidence_pack_json: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(PROMPT_SHA256_DOMAIN_V2);
    for field in [prompt_version, system_prompt, user_prompt, evidence_pack_json] {
        hasher.update((field.len() as u64).to_be_bytes());
        hasher.update(field.as_bytes());
    }
    hex::encode(hasher.finalize())
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

fn constant_time_eq_str(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    ab.ct_eq(bb).into()
}

/// Verify that `task.prompt_sha256` matches the locally recomputed v2 framed digest over the
/// immutable server prompt and evidence pack. Refuses tampered envelopes before touching any LLM adapter.
pub fn verify_task_prompt_integrity(task: &AnalysisTaskEnvelope) -> bool {
    let local_hash = compute_prompt_sha256(
        &task.prompt_version,
        &task.system_prompt,
        &task.user_prompt,
        &task.evidence_pack_json,
    );
    constant_time_eq_str(&local_hash, task.prompt_sha256.trim())
}

/// Returns `true` when `task.expires_at_utc` is missing, malformed, or at/before `now`.
fn is_task_expired_at(task: &AnalysisTaskEnvelope, now: DateTime<Utc>) -> bool {
    let raw = task.expires_at_utc.trim();
    if raw.is_empty() {
        return true;
    }
    let Ok(exp) = DateTime::parse_from_rfc3339(raw) else {
        return true;
    };
    now >= exp.with_timezone(&Utc)
}

/// Returns `false` when `QUANT_ANALYSIS_WORKER_ENABLED` is explicitly set to a falsy value.
pub fn is_analysis_worker_enabled() -> bool {
    match std::env::var("QUANT_ANALYSIS_WORKER_ENABLED") {
        Ok(raw) => !matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => true,
    }
}

/// Output produced by a local LLM or deterministic analysis executor for a single task.
#[derive(Debug, Clone)]
pub struct ExecutedAnalysis {
    pub model_id: String,
    pub model_provider: String,
    pub reasoning_effort: String,
    pub verdict: String,
    pub conviction: f64,
    pub fair_value_low: f64,
    pub fair_value_base: f64,
    pub fair_value_high: f64,
    pub output_json: Value,
    pub markdown_report: String,
    pub cited_metrics: BTreeMap<String, f64>,
    pub output_tokens: u64,
    pub input_tokens: Option<u64>,
    pub finish_reason: String,
    pub tool_calls: Vec<String>,
}

/// Pluggable local analysis executor (`openai_compatible`, `agent_swarm`, or explicit `deterministic`).
#[async_trait]
pub trait AnalysisExecutor: Send + Sync {
    async fn execute(
        &self,
        task: &AnalysisTaskEnvelope,
        chunk_tx: mpsc::Sender<String>,
    ) -> Result<ExecutedAnalysis>;
}

/// Worker configuration for running the outbound long-poll deep analysis loop.
#[derive(Debug, Clone)]
pub struct DeepAnalysisWorkerConfig {
    pub agent_id: String,
    pub wait_secs: u64,
}

/// Handle controlling a spawned background deep analysis worker task.
pub struct DeepAnalysisWorkerHandle {
    shutdown_tx: watch::Sender<bool>,
    join_handle: tokio::task::JoinHandle<()>,
}

impl DeepAnalysisWorkerHandle {
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join_handle.await;
    }
}

fn extract_ground_truth_metrics(evidence_pack_json: &str) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    let Ok(val) = serde_json::from_str::<Value>(evidence_pack_json) else {
        return out;
    };
    if let Some(gt) = val.get("ground_truth").and_then(Value::as_object) {
        for (k, v) in gt {
            if let Some(n) = v.as_f64().filter(|x| x.is_finite()) {
                out.insert(k.clone(), n);
            }
        }
    }
    if !out.contains_key("spot_price") {
        if let Some(sp) = val
            .get("spot_price")
            .and_then(Value::as_f64)
            .filter(|x| x.is_finite() && *x > 0.0)
        {
            out.insert("spot_price".to_owned(), sp);
        }
    }
    out
}

fn require_valid_spot_price(gt: &BTreeMap<String, f64>) -> Result<f64> {
    gt.get("spot_price")
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| anyhow!("evidence pack missing positive finite spot_price"))
}

fn split_utf8_chunks(text: &str, max_bytes: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let cap = max_bytes.max(64);
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < text.len() {
        let mut end = (start + cap).min(text.len());
        while end > start && !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            break;
        }
        chunks.push(text[start..end].to_owned());
        start = end;
    }
    chunks
}

fn trailing_utf8_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut start = text.len() - max_bytes;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_owned()
}

fn split_prefix_leaving_tail(text: &str, tail_bytes: usize) -> (&str, &str) {
    if text.len() <= tail_bytes {
        return ("", text);
    }
    let mut split_at = text.len() - tail_bytes;
    while split_at > 0 && !text.is_char_boundary(split_at) {
        split_at -= 1;
    }
    (&text[..split_at], &text[split_at..])
}

fn next_monotonic_ts(prev: DateTime<Utc>, candidate: DateTime<Utc>) -> DateTime<Utc> {
    if candidate > prev {
        candidate
    } else {
        prev + ChronoDuration::milliseconds(5)
    }
}

fn strip_optional_json_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest.find('\n').map_or(rest, |i| &rest[i + 1..]);
        if let Some(body) = after_lang.trim_end().strip_suffix("```") {
            return body.trim();
        }
    }
    trimmed
}

struct ParsedAnalysisMeta {
    model_id: String,
    model_provider: String,
    reasoning_effort: String,
    output_tokens: u64,
    input_tokens: Option<u64>,
    finish_reason: String,
    tool_calls: Vec<String>,
}

fn parse_llm_analysis_output(
    task: &AnalysisTaskEnvelope,
    raw_content: &str,
    gt: &BTreeMap<String, f64>,
    meta: ParsedAnalysisMeta,
) -> Result<ExecutedAnalysis> {
    let _spot = require_valid_spot_price(gt)?;
    let trimmed = raw_content.trim();
    if trimmed.is_empty() {
        bail!("LLM returned empty analysis content");
    }
    let parsed_val: Value = serde_json::from_str(strip_optional_json_fence(trimmed))
        .context("LLM returned non-JSON analysis output; refusing synthetic fallback")?;
    if !parsed_val.is_object() {
        bail!("LLM analysis output must be a JSON object");
    }

    let verdict = parsed_val
        .get("verdict")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_uppercase())
        .filter(|s| matches!(s.as_str(), "BUY" | "HOLD" | "SELL" | "AVOID"))
        .ok_or_else(|| {
            anyhow!("LLM analysis output missing valid verdict (expected BUY, HOLD, SELL, or AVOID)")
        })?;
    let conviction = parsed_val
        .get("conviction")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && (0.0..=100.0).contains(v))
        .ok_or_else(|| {
            anyhow!("LLM analysis output missing finite conviction in 0.0..=100.0")
        })?;
    let fv_base = parsed_val
        .get("fair_value_base")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && *v > 0.0)
        .ok_or_else(|| anyhow!("LLM analysis output missing positive finite fair_value_base"))?;
    let fv_low = match parsed_val.get("fair_value_low").filter(|v| !v.is_null()) {
        Some(v) => v
            .as_f64()
            .filter(|n| n.is_finite() && *n > 0.0 && *n <= fv_base)
            .ok_or_else(|| {
                anyhow!("LLM analysis output has invalid fair_value_low (expected 0 < low <= base)")
            })?,
        None => ((fv_base * 0.85) * 100.0).round() / 100.0,
    };
    let fv_high = match parsed_val.get("fair_value_high").filter(|v| !v.is_null()) {
        Some(v) => v
            .as_f64()
            .filter(|n| n.is_finite() && *n >= fv_base)
            .ok_or_else(|| {
                anyhow!("LLM analysis output has invalid fair_value_high (expected high >= base)")
            })?,
        None => ((fv_base * 1.15) * 100.0).round() / 100.0,
    };

    let markdown = parsed_val
        .get("markdown_report")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("LLM analysis output missing non-empty markdown_report"))?;

    let mut cited = BTreeMap::new();
    if let Some(obj) = parsed_val.get("cited_metrics").and_then(Value::as_object) {
        for (k, v) in obj {
            let Some(n) = v.as_f64() else {
                bail!("LLM analysis cited_metrics[{k:?}] must be numeric");
            };
            if !n.is_finite() {
                bail!("LLM analysis cited_metrics[{k:?}] must be finite");
            }
            cited.insert(k.clone(), n);
        }
    }

    let _ = task;
    Ok(ExecutedAnalysis {
        model_id: meta.model_id,
        model_provider: meta.model_provider,
        reasoning_effort: meta.reasoning_effort,
        verdict,
        conviction,
        fair_value_low: fv_low,
        fair_value_base: fv_base,
        fair_value_high: fv_high,
        output_json: parsed_val,
        markdown_report: markdown,
        cited_metrics: cited,
        output_tokens: meta.output_tokens,
        input_tokens: meta.input_tokens,
        finish_reason: meta.finish_reason,
        tool_calls: meta.tool_calls,
    })
}

/// Fail-closed executor returned by [`build_executor_from_config`] when the configured adapter is
/// misconfigured or unsupported, rather than silently downgrading to `DeterministicAnalysisExecutor`.
struct MisconfiguredAnalysisExecutor {
    reason: String,
}

#[async_trait]
impl AnalysisExecutor for MisconfiguredAnalysisExecutor {
    async fn execute(
        &self,
        _task: &AnalysisTaskEnvelope,
        _chunk_tx: mpsc::Sender<String>,
    ) -> Result<ExecutedAnalysis> {
        Err(anyhow!("{}", self.reason))
    }
}

/// Deterministic zero-LLM local executor that produces a strictly evidence-grounded analysis.
/// Selected ONLY when `adapter = deterministic` is explicitly configured.
#[derive(Debug, Clone)]
pub struct DeterministicAnalysisExecutor {
    pub model_id: String,
}

impl Default for DeterministicAnalysisExecutor {
    fn default() -> Self {
        Self {
            model_id: "deterministic-quant-v1".to_owned(),
        }
    }
}

#[async_trait]
impl AnalysisExecutor for DeterministicAnalysisExecutor {
    async fn execute(
        &self,
        task: &AnalysisTaskEnvelope,
        chunk_tx: mpsc::Sender<String>,
    ) -> Result<ExecutedAnalysis> {
        let gt = extract_ground_truth_metrics(&task.evidence_pack_json);
        let spot = require_valid_spot_price(&gt)?;
        let rsi = gt.get("rsi_14").copied();
        let sma50 = gt.get("sma_50").copied();
        let vix = gt.get("vix").copied();

        let (verdict, conviction, mult) = match (rsi, sma50) {
            (Some(r), Some(s50)) if r < 40.0 && spot >= s50 * 0.92 => ("BUY", 72.0, 1.12),
            (Some(r), _) if r > 75.0 => ("HOLD", 58.0, 0.98),
            _ => ("HOLD", 62.0, 1.05),
        };
        let fv_base = ((spot * mult) * 100.0).round() / 100.0;
        let fv_low = ((fv_base * 0.85) * 100.0).round() / 100.0;
        let fv_high = ((fv_base * 1.15) * 100.0).round() / 100.0;

        let mut lines = vec![
            format!(
                "## {} Deterministic Evidence-Grounded Analysis ({})",
                task.symbol, task.analysis_date_utc
            ),
            String::new(),
            format!(
                "**Verdict:** `{verdict}` (Conviction: {conviction:.1}%) · **Spot:** ${spot:.2} · **Fair Value Base:** ${fv_base:.2} (Range: ${fv_low:.2} – ${fv_high:.2})."
            ),
            String::new(),
            "### Verified Point-in-Time Evidence Summary".to_owned(),
        ];
        if let Some(r) = rsi {
            lines.push(format!("- Wilder RSI(14): {r:.2}"));
        }
        if let Some(s50) = sma50 {
            lines.push(format!("- 50-Day Simple Moving Average: ${s50:.2}"));
        }
        if let Some(v) = vix {
            lines.push(format!("- Macro VIX Level: {v:.2}"));
        }
        lines.push(format!(
            "- Grounded valuation band for {} reflects server-verified market data and balanced risk discipline.",
            task.symbol
        ));
        let markdown = lines.join("\n");

        for chunk in split_utf8_chunks(&markdown, STREAM_CHUNK_MAX_BYTES) {
            if chunk_tx.send(chunk).await.is_err() {
                break;
            }
        }

        let output_json = json!({
            "symbol": task.symbol,
            "verdict": verdict,
            "conviction": conviction,
            "fair_value_low": fv_low,
            "fair_value_base": fv_base,
            "fair_value_high": fv_high,
            "thesis": format!(
                "{} deterministic valuation anchors base fair value at ${fv_base:.2} against spot ${spot:.2}.",
                task.symbol
            ),
            "cited_metrics": gt,
        });

        Ok(ExecutedAnalysis {
            model_id: self.model_id.clone(),
            model_provider: "deterministic".to_owned(),
            reasoning_effort: "none".to_owned(),
            verdict: verdict.to_owned(),
            conviction,
            fair_value_low: fv_low,
            fair_value_base: fv_base,
            fair_value_high: fv_high,
            output_json,
            markdown_report: markdown,
            cited_metrics: gt,
            output_tokens: 0,
            input_tokens: None,
            finish_reason: "stop".to_owned(),
            tool_calls: vec!["read_evidence_pack".to_owned()],
        })
    }
}

/// Local OpenAI-compatible Chat Completions executor for federated deep stock analysis.
pub struct OpenAiAnalysisExecutor {
    base_url: String,
    model: String,
    api_key: String,
    timeout: Duration,
}

impl fmt::Debug for OpenAiAnalysisExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiAnalysisExecutor")
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field("api_key", &"[REDACTED]")
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl OpenAiAnalysisExecutor {
    pub fn new(
        base_url: impl Into<String>,
        model: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Result<Self> {
        let raw_base = base_url.into();
        let parsed = validate_openai_base_url(&raw_base)
            .map_err(|e| anyhow!("invalid openai_base_url: {e}"))?;
        let base = parsed.as_str().trim_end_matches('/').to_owned();
        let model = model.into().trim().to_owned();
        let raw_key = api_key.into();
        if model.is_empty() {
            return Err(anyhow!(
                "openai_model is required for OpenAiAnalysisExecutor"
            ));
        }
        let api_key = validate_api_key_header(&raw_key)
            .map_err(|e| anyhow!("invalid API key for OpenAiAnalysisExecutor: {e}"))?;
        Ok(Self {
            base_url: base,
            model,
            api_key,
            timeout: Duration::from_secs(120),
        })
    }
}

#[derive(Debug, Deserialize)]
struct ChatResp {
    #[serde(default)]
    model: Option<String>,
    choices: Vec<ChatChoice>,
    #[serde(default)]
    usage: Option<ChatUsage>,
}

#[derive(Debug, Deserialize)]
struct ChatChoice {
    message: ChatChoiceMessage,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ChatChoiceMessage {
    content: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ChatUsage {
    #[serde(default)]
    prompt_tokens: Option<u64>,
    #[serde(default)]
    completion_tokens: Option<u64>,
}

#[async_trait]
impl AnalysisExecutor for OpenAiAnalysisExecutor {
    async fn execute(
        &self,
        task: &AnalysisTaskEnvelope,
        chunk_tx: mpsc::Sender<String>,
    ) -> Result<ExecutedAnalysis> {
        let gt = extract_ground_truth_metrics(&task.evidence_pack_json);
        let _spot = require_valid_spot_price(&gt)?;

        let mut req_obj = serde_json::Map::new();
        req_obj.insert("model".to_owned(), json!(self.model));
        if !is_reasoning_model(&self.model) {
            req_obj.insert("temperature".to_owned(), json!(0.15));
        }
        req_obj.insert("response_format".to_owned(), json!({ "type": "json_object" }));
        req_obj.insert(
            "messages".to_owned(),
            json!([
                { "role": "system", "content": task.system_prompt },
                { "role": "user", "content": task.user_prompt }
            ]),
        );
        let req_body = Value::Object(req_obj);

        let resp_val =
            execute_chat_completion_via_sdk(&self.base_url, &self.api_key, self.timeout, &req_body)
                .await
                .map_err(|err| match err {
                    SdkCallError::HttpStatus { status, body } => {
                        anyhow!("LLM adapter returned HTTP {status}: {body}")
                    }
                    SdkCallError::Parse(msg) => {
                        anyhow!("failed parsing LLM chat completion JSON: {msg}")
                    }
                    other => anyhow!("LLM adapter request failed: {other}"),
                })?;

        let parsed: ChatResp =
            serde_json::from_value(resp_val).context("failed parsing LLM chat completion JSON")?;
        let first = parsed
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("LLM response contained no choices"))?;
        let content = first.message.content.unwrap_or_default();
        let finish_reason = first
            .finish_reason
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_owned());

        let executed = parse_llm_analysis_output(
            task,
            &content,
            &gt,
            ParsedAnalysisMeta {
                model_id: parsed.model.unwrap_or_else(|| self.model.clone()),
                model_provider: "openai_compatible".to_owned(),
                reasoning_effort: "standard".to_owned(),
                output_tokens: parsed
                    .usage
                    .as_ref()
                    .and_then(|u| u.completion_tokens)
                    .unwrap_or(0),
                input_tokens: parsed.usage.and_then(|u| u.prompt_tokens),
                finish_reason,
                tool_calls: vec!["read_evidence_pack".to_owned()],
            },
        )?;

        for chunk in split_utf8_chunks(&executed.markdown_report, STREAM_CHUNK_MAX_BYTES) {
            if chunk_tx.send(chunk).await.is_err() {
                break;
            }
        }
        Ok(executed)
    }
}

/// Federated deep-analysis executor routed through `agent-swarm` so the orchestrator cleanly
/// hides underlying sandbox/harness details (`agent_acp`, `agent_codex`, `agent_swarm`).
pub struct AgentSwarmAnalysisExecutor {
    adapter: AgentSwarmAdapter,
    agent_id: String,
}

impl fmt::Debug for AgentSwarmAnalysisExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentSwarmAnalysisExecutor")
            .field("agent_id", &self.agent_id)
            .field("adapter", &self.adapter)
            .finish()
    }
}

impl AgentSwarmAnalysisExecutor {
    pub fn new(adapter: AgentSwarmAdapter, agent_id: impl Into<String>) -> Self {
        Self {
            adapter,
            agent_id: agent_id.into(),
        }
    }
}

#[async_trait]
impl AnalysisExecutor for AgentSwarmAnalysisExecutor {
    async fn execute(
        &self,
        task: &AnalysisTaskEnvelope,
        chunk_tx: mpsc::Sender<String>,
    ) -> Result<ExecutedAnalysis> {
        let gt = extract_ground_truth_metrics(&task.evidence_pack_json);
        let _spot = require_valid_spot_price(&gt)?;

        let prompt = format!(
            "SYSTEM INSTRUCTIONS (verbatim):\n{}\n\nUSER PROMPT (verbatim):\n{}",
            task.system_prompt, task.user_prompt
        );
        let mut metadata = BTreeMap::new();
        metadata.insert("job_id".to_owned(), task.job_id.clone());
        metadata.insert("symbol".to_owned(), task.symbol.clone());
        metadata.insert("analysis_type".to_owned(), task.analysis_type.clone());
        metadata.insert("prompt_version".to_owned(), task.prompt_version.clone());

        let result = self
            .adapter
            .run_prompt_task(prompt, Some(self.agent_id.clone()), metadata)
            .await
            .map_err(|e| anyhow!("agent-swarm deep analysis execution failed: {e}"))?;

        let (input_tokens, output_tokens) = match result.usage {
            Some(u) => (Some(u.input_tokens), u.output_tokens),
            None => (None, 0),
        };
        let mut tool_calls = vec!["read_evidence_pack".to_owned()];
        for name in result.tool_names {
            if !tool_calls.contains(&name) {
                tool_calls.push(name);
            }
        }
        let model_id = self
            .adapter
            .configured_model()
            .unwrap_or("agent-swarm")
            .to_owned();

        let executed = parse_llm_analysis_output(
            task,
            &result.output,
            &gt,
            ParsedAnalysisMeta {
                model_id,
                model_provider: "agent_swarm".to_owned(),
                reasoning_effort: "standard".to_owned(),
                output_tokens,
                input_tokens,
                finish_reason: "stop".to_owned(),
                tool_calls,
            },
        )?;

        for chunk in split_utf8_chunks(&executed.markdown_report, STREAM_CHUNK_MAX_BYTES) {
            if chunk_tx.send(chunk).await.is_err() {
                break;
            }
        }
        Ok(executed)
    }
}

fn verify_cited_metrics_grounding(
    cited: &BTreeMap<String, f64>,
    gt: &BTreeMap<String, f64>,
) -> Result<(usize, usize)> {
    let mut verified = 0usize;
    let mut unmatched = 0usize;
    let mut mismatches = Vec::new();
    for (k, &claimed) in cited {
        if !claimed.is_finite() {
            mismatches.push(format!("{k}=non-finite"));
            continue;
        }
        let truth = gt
            .get(k)
            .copied()
            .or_else(|| gt.iter().find(|(gk, _)| gk.eq_ignore_ascii_case(k)).map(|(_, &v)| v));
        match truth {
            Some(exp) => {
                let rel = relative_error_pct(claimed, exp);
                let abs = (claimed - exp).abs();
                if rel <= GROUNDING_MAX_REL_ERROR_PCT + 1e-9 || abs <= GROUNDING_ABS_FLOOR + 1e-12 {
                    verified += 1;
                } else {
                    mismatches.push(format!("{k} claimed={claimed} expected={exp} rel={rel:.2}%"));
                }
            }
            None => {
                unmatched += 1;
            }
        }
    }
    if !mismatches.is_empty() {
        bail!(
            "grounding self-check failed ({} mismatch(es)): {}",
            mismatches.len(),
            mismatches.join("; ")
        );
    }
    Ok((verified, unmatched))
}

/// Process a single server-signed `AnalysisTaskEnvelope`:
/// 1. Verify `prompt_sha256` and `expires_at_utc` locally BEFORE invoking the executor.
/// 2. Stream markdown deltas (`<= 4 KiB` each) with an overlapping 256-byte DLP lookahead window.
/// 3. Run real grounding verification against `evidence_pack_json`, record strictly monotonic
///    trajectory, and post `POST .../complete`.
pub async fn process_analysis_task(
    client: &QuantVibeClient,
    agent_id: &str,
    task: &AnalysisTaskEnvelope,
    executor: &dyn AnalysisExecutor,
) -> Result<Option<AnalysisCompleteResponse>> {
    if !verify_task_prompt_integrity(task) {
        tracing::warn!(
            job_id = %task.job_id,
            symbol = %task.symbol,
            "refusing deep analysis task: local prompt_sha256 did not match server envelope"
        );
        return Ok(None);
    }
    if is_task_expired_at(task, Utc::now()) {
        tracing::warn!(
            job_id = %task.job_id,
            symbol = %task.symbol,
            expires_at_utc = %task.expires_at_utc,
            "refusing deep analysis task: envelope expired or has invalid expires_at_utc"
        );
        return Ok(None);
    }

    let issued_dt = DateTime::parse_from_rfc3339(&task.issued_at_utc)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    let started_dt = next_monotonic_ts(issued_dt, Utc::now());
    let step1_dt = next_monotonic_ts(started_dt, Utc::now());

    let (chunk_tx, mut chunk_rx) = mpsc::channel::<String>(32);
    let stream_client = client.clone();
    let stream_agent_id = agent_id.to_owned();
    let stream_job_id = task.job_id.clone();
    let stream_nonce = task.task_nonce.clone();

    let forward_fut = async move {
        let mut seq = 1u64;
        let mut pending = String::new();
        let mut sent_tail = String::new();
        let mut blocked_report: Option<crate::dlp::DlpScanReport> = None;

        while let Some(delta) = chunk_rx.recv().await {
            if blocked_report.is_some() {
                continue;
            }
            pending.push_str(&delta);
            if pending.len() > STREAM_DLP_OVERLAP_BYTES {
                let window = format!("{sent_tail}{pending}");
                let report = scan_text(&window, DlpScanMode::TelemetryPayload);
                if !report.passed {
                    tracing::warn!(
                        job_id = %stream_job_id,
                        violations = report.violations.len(),
                        "streaming DLP blocked deep analysis chunk across overlap window"
                    );
                    blocked_report = Some(report);
                    pending.clear();
                    continue;
                }
                let (flush_slice, keep_slice) =
                    split_prefix_leaving_tail(&pending, STREAM_DLP_OVERLAP_BYTES);
                let to_flush = flush_slice.to_owned();
                let to_keep = keep_slice.to_owned();
                pending = to_keep;
                for piece in split_utf8_chunks(&to_flush, STREAM_CHUNK_MAX_BYTES) {
                    let req = AnalysisStreamChunkRequest {
                        task_nonce: stream_nonce.clone(),
                        seq,
                        delta: piece.clone(),
                        phase: Some("analysis".to_owned()),
                    };
                    if let Err(err) = stream_client
                        .post_analysis_stream_chunk(&stream_agent_id, &stream_job_id, &req)
                        .await
                    {
                        if let QuantVibeClientError::DlpBlocked(rep) = err {
                            blocked_report = Some(rep);
                            pending.clear();
                            break;
                        }
                        tracing::warn!(
                            job_id = %stream_job_id,
                            seq,
                            error = %err,
                            "failed streaming deep analysis chunk"
                        );
                    } else {
                        let combined_tail = format!("{sent_tail}{piece}");
                        sent_tail = trailing_utf8_bytes(&combined_tail, STREAM_DLP_OVERLAP_BYTES);
                    }
                    seq = seq.saturating_add(1);
                }
            }
        }

        if blocked_report.is_none() && !pending.is_empty() {
            let window = format!("{sent_tail}{pending}");
            let report = scan_text(&window, DlpScanMode::TelemetryPayload);
            if !report.passed {
                tracing::warn!(
                    job_id = %stream_job_id,
                    violations = report.violations.len(),
                    "streaming DLP blocked final deep analysis chunk"
                );
                blocked_report = Some(report);
            } else {
                for piece in split_utf8_chunks(&pending, STREAM_CHUNK_MAX_BYTES) {
                    let req = AnalysisStreamChunkRequest {
                        task_nonce: stream_nonce.clone(),
                        seq,
                        delta: piece,
                        phase: Some("analysis".to_owned()),
                    };
                    if let Err(err) = stream_client
                        .post_analysis_stream_chunk(&stream_agent_id, &stream_job_id, &req)
                        .await
                    {
                        if let QuantVibeClientError::DlpBlocked(rep) = err {
                            blocked_report = Some(rep);
                            break;
                        }
                        tracing::warn!(
                            job_id = %stream_job_id,
                            seq,
                            error = %err,
                            "failed streaming final deep analysis chunk"
                        );
                    }
                    seq = seq.saturating_add(1);
                }
            }
        }

        blocked_report
    };

    let (executed_res, stream_blocked) = tokio::join!(executor.execute(task, chunk_tx), forward_fut);
    let executed = executed_res?;
    if let Some(report) = stream_blocked {
        return Err(QuantVibeClientError::DlpBlocked(report).into());
    }

    let gt = extract_ground_truth_metrics(&task.evidence_pack_json);
    let (verified_count, unmatched_count) =
        verify_cited_metrics_grounding(&executed.cited_metrics, &gt)?;

    let step2_dt = next_monotonic_ts(step1_dt, Utc::now());
    let step3_dt = next_monotonic_ts(step2_dt, Utc::now());
    let finished_dt = next_monotonic_ts(step3_dt, Utc::now());

    let trajectory = AnalysisTrajectory {
        system_prompt_sha256: sha256_hex(&task.system_prompt),
        user_prompt_sha256: sha256_hex(&task.user_prompt),
        started_at_utc: started_dt.to_rfc3339(),
        finished_at_utc: finished_dt.to_rfc3339(),
        steps: vec![
            AnalysisTrajectoryStep {
                step: "read_evidence_pack".to_owned(),
                timestamp_utc: step1_dt.to_rfc3339(),
                tool: Some("read_evidence_pack".to_owned()),
                detail: Some(format!("Verified prompt_sha256 for {}", task.symbol)),
            },
            AnalysisTrajectoryStep {
                step: "llm_inference".to_owned(),
                timestamp_utc: step2_dt.to_rfc3339(),
                tool: None,
                detail: Some(format!("Model {} completed synthesis", executed.model_id)),
            },
            AnalysisTrajectoryStep {
                step: "grounding_self_check".to_owned(),
                timestamp_utc: step3_dt.to_rfc3339(),
                tool: None,
                detail: Some(format!(
                    "Verified {verified_count} cited ground-truth metric(s) ({unmatched_count} unmatched)"
                )),
            },
        ],
        tool_calls: executed.tool_calls,
        output_tokens: executed.output_tokens,
        input_tokens: executed.input_tokens,
        finish_reason: executed.finish_reason,
    };

    let complete_req = AnalysisCompleteRequest {
        task_nonce: task.task_nonce.clone(),
        server_task_mac: task.server_task_mac.clone(),
        prompt_sha256: task.prompt_sha256.clone(),
        model_id: executed.model_id,
        model_provider: executed.model_provider,
        reasoning_effort: executed.reasoning_effort,
        verdict: executed.verdict,
        conviction: executed.conviction,
        fair_value_low: executed.fair_value_low,
        fair_value_base: executed.fair_value_base,
        fair_value_high: executed.fair_value_high,
        output_json: executed.output_json,
        markdown_report: executed.markdown_report,
        trajectory,
        cited_metrics: Some(executed.cited_metrics),
        agent_signature_ed25519: None,
    };

    let resp = client
        .post_analysis_complete(agent_id, &task.job_id, &complete_req)
        .await?;
    Ok(Some(resp))
}

/// Continuously long-polls QuantVibe Cloud for deep analysis tasks until `shutdown_rx` signals `true`.
pub async fn run_deep_analysis_worker_loop(
    client: QuantVibeClient,
    cfg: DeepAnalysisWorkerConfig,
    executor: Arc<dyn AnalysisExecutor>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    const MIN_EMPTY_POLL_INTERVAL: Duration = Duration::from_secs(1);
    let mut backoff_secs = 1u64;
    tracing::info!(
        agent_id = %cfg.agent_id,
        wait_secs = cfg.wait_secs,
        "started federated deep stock analysis long-poll worker"
    );
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        let poll_started = std::time::Instant::now();
        let poll_res = tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = client.poll_next_analysis_task(&cfg.agent_id, cfg.wait_secs) => res,
        };

        match poll_res {
            Ok(Some(task)) => {
                backoff_secs = 1;
                let task_res = tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            tracing::info!(
                                agent_id = %cfg.agent_id,
                                job_id = %task.job_id,
                                "aborting in-flight deep analysis task on worker shutdown"
                            );
                            break;
                        }
                        continue;
                    }
                    res = process_analysis_task(&client, &cfg.agent_id, &task, executor.as_ref()) => res,
                };
                if let Err(err) = task_res {
                    tracing::warn!(
                        agent_id = %cfg.agent_id,
                        job_id = %task.job_id,
                        error = %err,
                        "deep analysis task execution failed"
                    );
                }
            }
            Ok(None) => {
                backoff_secs = 1;
                let elapsed = poll_started.elapsed();
                if elapsed < MIN_EMPTY_POLL_INTERVAL {
                    let sleep_for = MIN_EMPTY_POLL_INTERVAL.saturating_sub(elapsed);
                    tokio::select! {
                        _ = shutdown_rx.changed() => {
                            if *shutdown_rx.borrow() {
                                break;
                            }
                        }
                        _ = tokio::time::sleep(sleep_for) => {}
                    }
                }
            }
            Err(err) => {
                tracing::debug!(
                    agent_id = %cfg.agent_id,
                    backoff_secs,
                    error = %err,
                    "deep analysis task long-poll error; backing off"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                }
                backoff_secs = backoff_secs.saturating_mul(2).min(MAX_BACKOFF_SECS);
            }
        }
    }
    tracing::info!(
        agent_id = %cfg.agent_id,
        "federated deep stock analysis worker stopped cleanly"
    );
}

fn build_swarm_executor_from_config(
    cfg: &AgentConfig,
    mode: SwarmAdapterMode,
    endpoint: String,
    harness: SwarmHarness,
) -> Result<Arc<dyn AnalysisExecutor>> {
    let swarm_token = resolve_secret_or_env(SecretKeyName::QuantvibeSwarmToken);
    let ai_key = resolve_secret_or_env(SecretKeyName::AgentAiApiKey);
    let isolation_policy = cfg
        .swarm_isolation_policy
        .as_deref()
        .map(SwarmIsolationPolicy::parse)
        .transpose()
        .map_err(|e| anyhow!("invalid swarm_isolation_policy: {e}"))?
        .unwrap_or_default();
    let adapter = AgentSwarmAdapter::new(
        mode,
        endpoint,
        harness,
        cfg.effective_swarm_model(),
        swarm_token,
    )
    .map_err(|e| anyhow!("failed initializing agent-swarm executor: {e}"))?
    .with_agent_ai_api_key(ai_key)
    .with_isolation_policy(isolation_policy)
    .without_quantvibe_endpoints();
    Ok(Arc::new(AgentSwarmAnalysisExecutor::new(
        adapter,
        cfg.agent_id.clone(),
    )))
}

/// Builds the deep-analysis executor for `cfg`, failing closed loudly instead of silently
/// downgrading LLM/swarm adapters to [`DeterministicAnalysisExecutor`].
pub fn try_build_executor_from_config(cfg: &AgentConfig) -> Result<Arc<dyn AnalysisExecutor>> {
    match cfg.adapter {
        AdapterKind::Deterministic => Ok(Arc::new(DeterministicAnalysisExecutor::default())),
        AdapterKind::OpenAiCompatible => {
            let api_key = resolve_secret_or_env(SecretKeyName::AgentAiApiKey).ok_or_else(|| {
                anyhow!(
                    "AGENT_AI_API_KEY (or OPENAI_API_KEY) is required for openai_compatible deep analysis worker"
                )
            })?;
            let exec =
                OpenAiAnalysisExecutor::new(&cfg.openai_base_url, &cfg.openai_model, api_key)?;
            Ok(Arc::new(exec))
        }
        AdapterKind::AgentSwarm | AdapterKind::AgentCodex | AdapterKind::AgentAcp => {
            let mode = match cfg.adapter {
                AdapterKind::AgentCodex => SwarmAdapterMode::Codex,
                AdapterKind::AgentAcp => SwarmAdapterMode::Acp,
                _ => SwarmAdapterMode::Swarm,
            };
            let endpoint = cfg.effective_swarm_endpoint().ok_or_else(|| {
                anyhow!(
                    "swarm_endpoint (or QUANTVIBE_SWARM_ENDPOINT) is required for {} deep analysis worker",
                    cfg.adapter
                )
            })?;
            let harness = cfg
                .effective_swarm_harness()
                .map_err(|e| anyhow!("invalid swarm_harness: {e}"))?;
            build_swarm_executor_from_config(cfg, mode, endpoint, harness)
        }
        AdapterKind::CodexCli | AdapterKind::McpExternal => {
            if let Some(endpoint) = cfg
                .swarm_endpoint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let (mode, default_harness) = match cfg.adapter {
                    AdapterKind::CodexCli => (SwarmAdapterMode::Codex, SwarmHarness::Codex),
                    _ => (SwarmAdapterMode::Acp, SwarmHarness::Acp),
                };
                let harness = cfg
                    .effective_swarm_harness()
                    .unwrap_or(default_harness);
                return build_swarm_executor_from_config(cfg, mode, endpoint.to_owned(), harness);
            }
            bail!(
                "adapter `{}` cannot run federated deep analysis without a configured swarm_endpoint (refusing silent deterministic fallback)",
                cfg.adapter
            )
        }
    }
}

/// Builds the deep-analysis executor for `cfg`. If the configured adapter is misconfigured or
/// lacks required credentials/endpoints, returns a fail-closed executor that emits an explicit
/// error on `execute()` rather than silently running [`DeterministicAnalysisExecutor`].
pub fn build_executor_from_config(cfg: &AgentConfig) -> Arc<dyn AnalysisExecutor> {
    match try_build_executor_from_config(cfg) {
        Ok(exec) => exec,
        Err(err) => Arc::new(MisconfiguredAnalysisExecutor {
            reason: err.to_string(),
        }),
    }
}

/// Spawn the background deep analysis worker when `quant-agent daemon` runs with `api_base_url`
/// and a QuantVibe bearer token configured (opt-out via `QUANT_ANALYSIS_WORKER_ENABLED=false`).
pub fn maybe_spawn_for_cli(cli: &Cli) -> Option<DeepAnalysisWorkerHandle> {
    if !is_analysis_worker_enabled() {
        return None;
    }
    let config_path = match &cli.command {
        Commands::Daemon(args) => args.config.as_deref(),
        _ => return None,
    };
    let (cfg, _) = load_effective_config(config_path).ok()?;
    if cfg.agent_id.trim().is_empty() || cfg.api_base_url.trim().is_empty() {
        return None;
    }
    let api_key = resolve_secret_or_env(SecretKeyName::QuantvibeApiKey)?;
    let client = QuantVibeClient::from_config(&cfg, Some(api_key)).ok()?;
    let executor = match try_build_executor_from_config(&cfg) {
        Ok(exec) => exec,
        Err(err) => {
            tracing::error!(
                agent_id = %cfg.agent_id,
                adapter = %cfg.adapter,
                error = %err,
                "deep analysis worker not started: executor configuration invalid"
            );
            return None;
        }
    };
    let worker_cfg = DeepAnalysisWorkerConfig {
        agent_id: cfg.agent_id.clone(),
        wait_secs: DEFAULT_LONG_POLL_WAIT_SECS,
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let join_handle = tokio::spawn(run_deep_analysis_worker_loop(
        client,
        worker_cfg,
        executor,
        shutdown_rx,
    ));
    Some(DeepAnalysisWorkerHandle {
        shutdown_tx,
        join_handle,
    })
}
