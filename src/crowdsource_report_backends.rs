//! Wire payloads and independent ticker research backends for Layer 2 crowdsourcing.

use crate::crowdsource_report::build_http_client;
use crate::crowdsource_report::guard::is_test_loopback_http;
use crate::crowdsource_report::{AttestationEnvelope, Layer2TickerReportResult};
use crate::dlp::redact_secrets;
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use prost::Message;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::Client;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;
use url::Url;

mod json_string_or_value {
    use super::*;

    pub fn serialize<S: Serializer>(raw: &str, ser: S) -> std::result::Result<S::Ok, S::Error> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Value::Null.serialize(ser);
        }
        match serde_json::from_str::<Value>(trimmed) {
            Ok(val) => val.serialize(ser),
            Err(_) => raw.serialize(ser),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> std::result::Result<String, D::Error> {
        let val = Value::deserialize(de)?;
        match val {
            Value::Null => Ok(String::new()),
            Value::String(s) => Ok(s),
            other => serde_json::to_string(&other).map_err(serde::de::Error::custom),
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Canonical Protobuf (`quantvibe.v1`) wire payloads & research backends
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct ReportSource {
    #[prost(string, tag = "1")]
    pub url: String,
    #[prost(string, tag = "2")]
    #[serde(default)]
    pub title: String,
    #[prost(string, optional, tag = "3")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<String>,
    #[prost(string, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at_utc: Option<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct ReportKeyClaim {
    #[prost(string, tag = "1")]
    #[serde(default)]
    pub claim_id: String,
    #[prost(string, tag = "2")]
    pub statement: String,
    #[prost(string, optional, tag = "3")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_key: Option<String>,
    #[prost(double, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_value: Option<f64>,
    #[prost(string, optional, tag = "5")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
}

pub type KeyClaim = ReportKeyClaim;

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct GroundingMismatch {
    #[prost(string, tag = "1")]
    pub metric: String,
    #[prost(double, tag = "2")]
    pub cited: f64,
    #[prost(double, tag = "3")]
    pub ground_truth: f64,
    #[prost(double, tag = "4")]
    pub rel_error_pct: f64,
    #[prost(double, tag = "5")]
    pub abs_error: f64,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct GroundingAudit {
    #[prost(bool, tag = "1")]
    pub passed: bool,
    #[prost(double, tag = "2")]
    pub tolerance_pct: f64,
    #[prost(double, tag = "3")]
    pub abs_pct_floor: f64,
    #[prost(uint64, tag = "4")]
    pub claims_checked: u64,
    #[prost(uint64, tag = "5")]
    pub claims_verified: u64,
    #[prost(double, tag = "6")]
    pub max_abs_error_pct: f64,
    #[prost(message, repeated, tag = "7")]
    #[serde(default)]
    pub mismatches: Vec<GroundingMismatch>,
    #[prost(string, repeated, tag = "8")]
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct TickerIntelligenceReport {
    #[prost(string, tag = "1")]
    pub symbol: String,
    #[prost(string, tag = "2")]
    pub cadence: String,
    #[prost(string, tag = "3")]
    pub report_date: String,
    #[prost(string, tag = "4")]
    #[serde(default)]
    pub stance: String,
    #[prost(double, tag = "5")]
    #[serde(default)]
    pub confidence: f64,
    #[prost(string, tag = "6")]
    #[serde(default)]
    pub headline_en: String,
    #[prost(string, tag = "7")]
    #[serde(default)]
    pub headline_zh: String,
    #[prost(string, tag = "8")]
    #[serde(default)]
    pub report_markdown_en: String,
    #[prost(string, tag = "9")]
    #[serde(default)]
    pub report_markdown_zh: String,
    #[prost(btree_map = "string, double", tag = "10")]
    #[serde(default)]
    pub cited_metrics: BTreeMap<String, f64>,
    #[prost(message, repeated, tag = "11")]
    #[serde(default)]
    pub sources: Vec<ReportSource>,
    #[prost(string, repeated, tag = "12")]
    #[serde(default)]
    pub dissenting_notes: Vec<String>,
    #[prost(string, repeated, tag = "13")]
    #[serde(default)]
    pub contributor_agent_ids: Vec<String>,
    #[prost(string, optional, tag = "14")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at_utc: Option<String>,
    #[prost(message, optional, tag = "15")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grounding_audit: Option<GroundingAudit>,
}

pub type CachedTickerReport = TickerIntelligenceReport;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TickerReportLookupResponse {
    pub status: String,
    #[serde(default)]
    pub report: Option<TickerIntelligenceReport>,
    #[serde(default)]
    pub can_join_consensus: bool,
    #[serde(default)]
    pub retry_after_secs: Option<u64>,
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub phase: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct TickerClaimRequest {
    #[prost(string, tag = "1")]
    pub agent_id: String,
    #[prost(string, tag = "2")]
    pub cadence: String,
    #[prost(string, tag = "3")]
    pub report_date: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct TickerClaimResponse {
    #[prost(string, tag = "1")]
    pub lease_id: String,
    #[prost(string, tag = "2")]
    #[serde(default)]
    pub role: String,
    #[prost(string, tag = "3")]
    #[serde(default)]
    pub symbol: String,
    #[prost(string, tag = "4")]
    #[serde(default)]
    pub cadence: String,
    #[prost(string, tag = "5")]
    #[serde(default)]
    pub report_date: String,
    #[prost(string, tag = "6")]
    pub official_prompt_template: String,
    #[prost(string, tag = "7")]
    pub prompt_digest_sha256: String,
    #[prost(string, tag = "8")]
    #[serde(
        rename = "ground_truth_pack",
        alias = "ground_truth_pack_json",
        default,
        with = "json_string_or_value"
    )]
    pub ground_truth_pack_json: String,
    #[prost(string, tag = "9")]
    pub pack_digest_sha256: String,
    #[prost(string, tag = "10")]
    pub nonce: String,
    #[prost(string, tag = "11")]
    pub lease_mac: String,
    #[prost(string, repeated, tag = "12")]
    #[serde(default)]
    pub allowed_models: Vec<String>,
    #[prost(string, repeated, tag = "13")]
    #[serde(default)]
    pub allowed_provider_hosts: Vec<String>,
    #[prost(string, optional, tag = "14")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_url: Option<String>,
    #[prost(string, optional, tag = "15")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    #[prost(string, optional, tag = "16")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[prost(string, optional, tag = "17")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_utc: Option<String>,
    #[prost(uint64, optional, tag = "18")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initiator_grace_secs: Option<u64>,
}

impl TickerClaimResponse {
    pub fn ground_truth_pack_value(&self) -> Value {
        serde_json::from_str(&self.ground_truth_pack_json).unwrap_or(Value::Null)
    }
}

pub type ClaimTickerReportResponse = TickerClaimResponse;

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct TickerSubmissionRequest {
    #[prost(string, tag = "1")]
    pub lease_id: String,
    #[prost(string, tag = "2")]
    pub agent_id: String,
    #[prost(string, tag = "3")]
    pub stance: String,
    #[prost(double, tag = "4")]
    pub confidence: f64,
    #[prost(string, tag = "5")]
    pub headline_en: String,
    #[prost(string, tag = "6")]
    pub headline_zh: String,
    #[prost(string, tag = "7")]
    pub report_markdown_en: String,
    #[prost(string, tag = "8")]
    pub report_markdown_zh: String,
    #[prost(btree_map = "string, double", tag = "9")]
    #[serde(default)]
    pub cited_metrics: BTreeMap<String, f64>,
    #[prost(message, repeated, tag = "10")]
    #[serde(default)]
    pub sources: Vec<ReportSource>,
    #[prost(message, repeated, tag = "11")]
    #[serde(default)]
    pub key_claims: Vec<ReportKeyClaim>,
    #[prost(message, optional, tag = "12")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attestation: Option<AttestationEnvelope>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerSubmission {
    pub agent_id: String,
    #[serde(default)]
    pub stance: String,
    #[serde(default)]
    pub confidence: f64,
    #[serde(default)]
    pub headline_en: String,
    #[serde(default)]
    pub headline_zh: String,
    #[serde(default)]
    pub report_markdown_en: String,
    #[serde(default)]
    pub report_markdown_zh: String,
    #[serde(default)]
    pub cited_metrics: BTreeMap<String, f64>,
    #[serde(default)]
    pub sources: Vec<ReportSource>,
    #[serde(default)]
    pub key_claims: Vec<ReportKeyClaim>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct SubmissionDiscrepancy {
    #[prost(string, tag = "1")]
    #[serde(default)]
    pub discrepancy_id: String,
    #[prost(string, tag = "2")]
    #[serde(default)]
    pub kind: String,
    #[prost(string, tag = "3")]
    pub target_agent_id: String,
    #[prost(string, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_key: Option<String>,
    #[prost(double, optional, tag = "5")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_value: Option<f64>,
    #[prost(string, optional, tag = "6")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[prost(string, optional, tag = "7")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_stance: Option<String>,
    #[prost(string, tag = "8")]
    #[serde(default)]
    pub description: String,
}

pub type RoundDiscrepancy = SubmissionDiscrepancy;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoundStatusResponse {
    pub lease_id: String,
    pub phase: String,
    #[serde(default)]
    pub peer_submissions_unlocked: bool,
    #[serde(default)]
    pub consensus_ready: bool,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub initiator_agent_id: Option<String>,
    #[serde(default)]
    pub initiator_deadline_passed: bool,
    #[serde(default)]
    pub retry_after_secs: Option<u64>,
    #[serde(default)]
    pub peer_submissions: Vec<PeerSubmission>,
    #[serde(default)]
    pub discrepancies: Vec<SubmissionDiscrepancy>,
    #[serde(default)]
    pub room_url: Option<String>,
    #[serde(default)]
    pub room_id: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub finalized_report: Option<TickerIntelligenceReport>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct PeerFactCheckItem {
    #[prost(string, optional, tag = "1")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discrepancy_id: Option<String>,
    #[prost(string, tag = "2")]
    pub checker_agent_id: String,
    #[prost(string, tag = "3")]
    pub target_agent_id: String,
    #[prost(string, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_key: Option<String>,
    #[prost(double, optional, tag = "5")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_value: Option<f64>,
    #[prost(double, optional, tag = "6")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_value: Option<f64>,
    #[prost(string, optional, tag = "7")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[prost(string, tag = "8")]
    pub verdict: String,
    #[prost(string, tag = "9")]
    pub note: String,
}

pub type FactCheckItem = PeerFactCheckItem;

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct TickerFactCheckRequest {
    #[prost(string, tag = "1")]
    pub lease_id: String,
    #[prost(string, tag = "2")]
    pub agent_id: String,
    #[prost(message, repeated, tag = "3")]
    #[serde(default)]
    pub checks: Vec<PeerFactCheckItem>,
    #[prost(string, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_thread_id: Option<String>,
    #[prost(uint64, tag = "5")]
    #[serde(default)]
    pub room_turns_posted: u64,
}

pub type FactCheckSubmitRequest = TickerFactCheckRequest;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FactCheckSubmitResponse {
    #[serde(default)]
    pub consensus_ready: bool,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub initiator_deadline_passed: bool,
    #[serde(default)]
    pub accepted_count: usize,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct TickerContributeRequest {
    #[prost(string, tag = "1")]
    pub lease_id: String,
    #[prost(string, tag = "2")]
    pub agent_id: String,
    #[prost(string, tag = "3")]
    pub symbol: String,
    #[prost(string, tag = "4")]
    pub cadence: String,
    #[prost(string, tag = "5")]
    pub report_date: String,
    #[prost(string, tag = "6")]
    pub stance: String,
    #[prost(double, tag = "7")]
    pub confidence: f64,
    #[prost(string, tag = "8")]
    pub headline_en: String,
    #[prost(string, tag = "9")]
    pub headline_zh: String,
    #[prost(string, tag = "10")]
    pub report_markdown_en: String,
    #[prost(string, tag = "11")]
    pub report_markdown_zh: String,
    #[prost(btree_map = "string, double", tag = "12")]
    #[serde(default)]
    pub cited_metrics: BTreeMap<String, f64>,
    #[prost(message, repeated, tag = "13")]
    #[serde(default)]
    pub sources: Vec<ReportSource>,
    #[prost(string, repeated, tag = "14")]
    #[serde(default)]
    pub dissenting_notes: Vec<String>,
    #[prost(string, repeated, tag = "15")]
    #[serde(default)]
    pub contributor_agent_ids: Vec<String>,
}

pub type ContributeTickerReportRequest = TickerContributeRequest;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingConsensusInvitation {
    pub symbol: String,
    pub cadence: String,
    pub report_date: String,
    #[serde(default)]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub expires_at_utc: Option<String>,
    #[serde(default)]
    pub initiator_agent_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct PendingInvitationsResponse {
    #[serde(default)]
    pub(super) invitations: Vec<PendingConsensusInvitation>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingJoinOutcome {
    pub symbol: String,
    pub cadence: String,
    pub report_date: String,
    pub lease_id: Option<String>,
    pub result: std::result::Result<Layer2TickerReportResult, String>,
}

/// Immutable input supplied to a [`TickerResearchBackend`].
#[derive(Debug, Clone)]
pub struct TickerResearchInput {
    pub symbol: String,
    pub cadence: String,
    pub report_date: String,
    pub official_prompt_template: String,
    pub ground_truth_pack: Value,
    pub ground_truth_pack_json: String,
}

/// Independent research output produced before seeing peer submissions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TickerResearchOutput {
    pub stance: String,
    pub confidence: f64,
    pub headline_en: String,
    pub headline_zh: String,
    pub report_markdown_en: String,
    pub report_markdown_zh: String,
    #[serde(default)]
    pub cited_metrics: BTreeMap<String, f64>,
    #[serde(default)]
    pub sources: Vec<ReportSource>,
    #[serde(default)]
    pub key_claims: Vec<KeyClaim>,
}

/// Independent ticker research backend (vanilla OpenAI-compatible or deterministic pack).
#[async_trait]
pub trait TickerResearchBackend: Send + Sync {
    async fn research(&self, input: &TickerResearchInput) -> Result<TickerResearchOutput>;
}

/// Vanilla OpenAI-compatible backend sending strictly the official prompt template and
/// Ground-Truth Pack JSON with zero user system prompts or tool declarations.
pub struct OpenAiVanillaBackend {
    base_url: String,
    model: String,
    api_key: String,
    http: Client,
}

impl OpenAiVanillaBackend {
    pub fn new(
        base_url: impl Into<String>,
        model: impl Into<String>,
        api_key: impl Into<String>,
    ) -> Result<Self> {
        let base_url = base_url.into().trim().trim_end_matches('/').to_owned();
        let model = model.into().trim().to_owned();
        let api_key = api_key.into().trim().to_owned();
        let parsed = Url::parse(&base_url).context("invalid provider_base_url")?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            bail!("provider_base_url must not contain embedded credentials");
        }
        if parsed.scheme() != "https" && !is_test_loopback_http(&parsed) {
            bail!("OpenAiVanillaBackend requires https:// provider_base_url");
        }
        if model.is_empty() {
            bail!("model_id must not be empty");
        }
        if api_key.is_empty() {
            bail!("provider API key must not be empty");
        }
        Ok(Self {
            base_url,
            model,
            api_key,
            http: build_http_client(Duration::from_secs(120))?,
        })
    }
}

#[async_trait]
impl TickerResearchBackend for OpenAiVanillaBackend {
    async fn research(&self, input: &TickerResearchInput) -> Result<TickerResearchOutput> {
        let payload = json!({
            "model": self.model,
            "temperature": 0.2,
            "response_format": { "type": "json_object" },
            "messages": [
                { "role": "system", "content": input.official_prompt_template },
                { "role": "user", "content": input.ground_truth_pack_json }
            ]
        });
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let mut auth = HeaderValue::from_str(&format!("Bearer {}", self.api_key))
            .context("invalid provider Authorization header")?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);

        let url = format!("{}/chat/completions", self.base_url);
        let resp = self
            .http
            .post(&url)
            .headers(headers)
            .json(&payload)
            .send()
            .await
            .map_err(|e| anyhow!("vanilla LLM request failed: {}", e.without_url()))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!(
                "vanilla LLM returned HTTP {}: {}",
                status.as_u16(),
                redact_secrets(&body, &[&self.api_key])
            );
        }
        let parsed: Value = serde_json::from_str(&body).context("invalid LLM JSON response")?;
        let content = parsed
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("vanilla LLM returned empty message content"))?;
        let mut out: TickerResearchOutput =
            serde_json::from_str(content).context("vanilla LLM content is not valid report JSON")?;
        out.stance = normalize_stance(&out.stance);
        out.confidence = if out.confidence.is_finite() {
            out.confidence.clamp(0.0, 1.0)
        } else {
            0.5
        };
        out.cited_metrics.retain(|_, v| v.is_finite());
        Ok(out)
    }
}

/// Zero-LLM backend generating a strictly Ground-Truth-Pack-derived report (`--deterministic-only`).
#[derive(Debug, Clone)]
pub struct DeterministicPackBackend {
    pub model_id: String,
}

impl Default for DeterministicPackBackend {
    fn default() -> Self {
        Self {
            model_id: "deterministic-pack-v1".to_owned(),
        }
    }
}

#[async_trait]
impl TickerResearchBackend for DeterministicPackBackend {
    async fn research(&self, input: &TickerResearchInput) -> Result<TickerResearchOutput> {
        let metrics = extract_ground_truth_metrics(&input.ground_truth_pack);
        let sources = extract_pack_sources(&input.ground_truth_pack);
        let delta = metrics
            .get("change_pct")
            .or_else(|| metrics.get("return_1d_pct"))
            .or_else(|| metrics.get("return_5d_pct"))
            .copied();
        let stance = match delta {
            Some(d) if d >= 1.5 => "bullish",
            Some(d) if d <= -1.5 => "bearish",
            _ => "neutral",
        }
        .to_owned();
        let confidence = if metrics.is_empty() { 0.4 } else { 0.65 };
        let metric_lines = if metrics.is_empty() {
            "- No numeric metrics supplied in Ground-Truth Pack.".to_owned()
        } else {
            metrics
                .iter()
                .map(|(k, v)| format!("- `{k}`: {v:.4}"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let key_claims = metrics
            .iter()
            .take(8)
            .enumerate()
            .map(|(idx, (k, v))| KeyClaim {
                claim_id: format!("gt_{}", idx + 1),
                statement: format!("{} reports {} = {:.4} in Ground-Truth Pack.", input.symbol, k, v),
                metric_key: Some(k.clone()),
                claimed_value: Some(*v),
                source_url: sources.first().map(|s| s.url.clone()),
            })
            .collect();
        let headline_en = format!(
            "{} {} deterministic pack snapshot ({}): {}",
            input.symbol, input.cadence, input.report_date, stance
        );
        let headline_zh = format!(
            "{} {} 确定性数据包摘要（{}）：{}",
            input.symbol, input.cadence, input.report_date, stance
        );
        let report_markdown_en = format!(
            "# {} ({}, {})\n\n**Stance:** {} (confidence {:.2})\n\n## Verified Metrics\n{}\n",
            input.symbol, input.cadence, input.report_date, stance, confidence, metric_lines
        );
        let report_markdown_zh = format!(
            "# {}（{}，{}）\n\n**观点：** {}（置信度 {:.2}）\n\n## 已核验指标\n{}\n",
            input.symbol, input.cadence, input.report_date, stance, confidence, metric_lines
        );
        Ok(TickerResearchOutput {
            stance,
            confidence,
            headline_en,
            headline_zh,
            report_markdown_en,
            report_markdown_zh,
            cited_metrics: metrics,
            sources,
            key_claims,
        })
    }
}

// ---------------------------------------------------------------------------
// 4. Cross-agent fact-checking, agent-room discussion & consensus merge
// ---------------------------------------------------------------------------

impl fmt::Debug for OpenAiVanillaBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiVanillaBackend")
            .field("base_url", &self.base_url)
            .field("model", &self.model)
            .field("api_key", &"[REDACTED]")
            .finish()
    }
}

pub(super) fn extract_ground_truth_metrics(pack: &Value) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for section in ["metrics", "ground_truth"] {
        if let Some(obj) = pack.get(section).and_then(Value::as_object) {
            for (k, v) in obj {
                if let Some(n) = v.as_f64().filter(|x| x.is_finite()) {
                    out.insert(k.clone(), n);
                }
            }
        }
    }
    if let Some(obj) = pack.as_object() {
        for (k, v) in obj {
            if let Some(n) = v.as_f64().filter(|x| x.is_finite()) {
                out.entry(k.clone()).or_insert(n);
            }
        }
    }
    out
}

fn extract_pack_sources(pack: &Value) -> Vec<ReportSource> {
    let Some(arr) = pack.get("sources").and_then(Value::as_array) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|item| {
            if let Some(url) = item.as_str() {
                return Some(ReportSource {
                    url: url.to_owned(),
                    title: String::new(),
                    publisher: None,
                    published_at_utc: None,
                });
            }
            serde_json::from_value::<ReportSource>(item.clone()).ok()
        })
        .filter(|s| !s.url.trim().is_empty())
        .collect()
}

pub(super) fn normalize_stance(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "bullish" | "buy" | "overweight" => "bullish".to_owned(),
        "bearish" | "sell" | "underweight" | "avoid" => "bearish".to_owned(),
        _ => "neutral".to_owned(),
    }
}
