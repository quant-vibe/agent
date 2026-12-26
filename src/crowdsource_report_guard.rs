//! Strict clean-room vanilla launch guard, binary SHA-256 digest, attestation envelope,
//! and optional external TLSNotary prover client.

use crate::config::{AgentConfig, DEFAULT_MCP_BASE_URL, DEFAULT_OPENAI_BASE_URL};
use crate::config::UploadPolicy;
use crate::dlp::{scan_json, DlpScanMode};
use crate::quantvibe_client::{assert_no_platform_forbidden_headers, validate_upload_target};
use crate::symbols::canonicalize_symbol;
use chrono::NaiveDate;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode};
use serde::de::DeserializeOwned;
use crate::deep_analysis_worker::sha256_hex;
use crate::dlp::redact_secrets;
use crate::quantvibe_client::is_loopback_host;
use crate::ui_config::PromptMode;
use anyhow::{anyhow, bail, Context, Result};
use reqwest::header::ACCEPT;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use super::{
    RoundStatusResponse, TickerCrowdsourceConfig, TickerIntelligenceReport,
    TickerReportLookupResponse,
};
use prost::Message;
use thiserror::Error;
use url::Url;

static CURRENT_BINARY_SHA256: OnceLock<String> = OnceLock::new();
// ---------------------------------------------------------------------------
// 2. Strict vanilla clean-room anti-spoofing guard & attestation
// ---------------------------------------------------------------------------

/// Launch configuration inspected fail-closed before participating in crowdsourced rounds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VanillaLaunchSpec {
    pub agent_id: String,
    pub model_id: String,
    pub provider_base_url: String,
    pub custom_prompt_present: bool,
    pub custom_skills_loaded: bool,
    pub custom_plugins_loaded: bool,
    pub custom_mcp_overrides: bool,
    pub custom_base_url_override: bool,
    pub allowed_models: Vec<String>,
    pub allowed_provider_hosts: Vec<String>,
}

/// Returns `true` iff `base_url` is a canonical HTTPS `/v1` endpoint with default port (443),
/// no embedded credentials, no query or fragment, and a host matching `allowed_provider_hosts`.
pub fn is_allowlisted_provider_base_url(base_url: &str, allowed_provider_hosts: &[String]) -> bool {
    let trimmed = base_url.trim();
    if trimmed.is_empty() || allowed_provider_hosts.is_empty() {
        return false;
    }
    let Ok(parsed) = Url::parse(trimmed) else {
        return false;
    };
    if parsed.scheme() != "https"
        || parsed.port().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return false;
    }
    let canonical_path = parsed.path().trim_end_matches('/');
    if canonical_path != "/v1" {
        return false;
    }
    let Some(host) = parsed.host_str().map(str::trim).filter(|h| !h.is_empty()) else {
        return false;
    };
    allowed_provider_hosts
        .iter()
        .any(|allowed| allowed.trim().eq_ignore_ascii_case(host))
}

impl VanillaLaunchSpec {
    /// Builds a [`VanillaLaunchSpec`] conservatively from an [`AgentConfig`].
    pub fn from_agent_config(
        cfg: &AgentConfig,
        model_id: impl Into<String>,
        provider_base_url: impl Into<String>,
        allowed_models: Vec<String>,
        allowed_provider_hosts: Vec<String>,
    ) -> Self {
        let model = model_id.into();
        let base_url = provider_base_url.into();
        let custom_prompt_present = cfg
            .custom_system_prompt
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
            || cfg.prompt_mode == PromptMode::CustomOverride
            || !cfg.enabled_prompt_modules.is_empty()
            || cfg
                .strategy_file
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
        let mcp = cfg.mcp_base_url.trim().trim_end_matches('/');
        let custom_mcp_overrides =
            !mcp.is_empty() && !mcp.eq_ignore_ascii_case(DEFAULT_MCP_BASE_URL);
        let base_trimmed = base_url.trim().trim_end_matches('/');
        let custom_base_url_override = !base_trimmed.is_empty()
            && !base_trimmed.eq_ignore_ascii_case(DEFAULT_OPENAI_BASE_URL)
            && !is_allowlisted_provider_base_url(&base_url, &allowed_provider_hosts);
        Self {
            agent_id: cfg.agent_id.clone(),
            model_id: model,
            provider_base_url: base_url,
            custom_prompt_present,
            custom_skills_loaded: env_flag_truthy("QUANTVIBE_CUSTOM_SKILLS_LOADED"),
            custom_plugins_loaded: env_flag_truthy("QUANTVIBE_CUSTOM_PLUGINS_LOADED"),
            custom_mcp_overrides,
            custom_base_url_override,
            allowed_models,
            allowed_provider_hosts,
        }
    }
}

/// Fail-closed violation returned by [`VanillaCrowdsourceGuard::validate`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum VanillaViolation {
    #[error("agent_id must not be empty")]
    EmptyAgentId,
    #[error("model_id must not be empty")]
    EmptyModelId,
    #[error("custom prompts must be disabled in vanilla crowdsource mode")]
    CustomPromptPresent,
    #[error("custom skills must be disabled in vanilla crowdsource mode")]
    CustomSkillsLoaded,
    #[error("custom plugins must be disabled in vanilla crowdsource mode")]
    CustomPluginsLoaded,
    #[error("custom MCP overrides must be disabled in vanilla crowdsource mode")]
    CustomMcpOverrides,
    #[error("custom provider base URL override must be disabled in vanilla crowdsource mode")]
    CustomBaseUrlOverride,
    #[error("invalid provider_base_url: {0}")]
    InvalidProviderBaseUrl(String),
    #[error("provider_base_url scheme `{0}` rejected; https:// is required")]
    InsecureProviderScheme(String),
    #[error("provider host `{host}` is not in allowed_provider_hosts")]
    ProviderHostNotAllowed { host: String },
    #[error("model_id `{model_id}` is not in allowed_models")]
    ModelNotAllowed { model_id: String },
    #[error("unable to compute current binary SHA-256: {0}")]
    BinaryDigestUnavailable(String),
}

/// Canonical validated launch identity produced by [`VanillaCrowdsourceGuard::validate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedVanillaLaunch {
    pub agent_id: String,
    pub model_id: String,
    pub provider_host: String,
    pub binary_sha256: String,
    pub vanilla_flags_hash: String,
}

/// Optional TLSNotary session proof matching `quantvibe.v1.TlsNotaryProof`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct TlsNotaryProof {
    #[prost(string, tag = "1")]
    pub provider_host: String,
    #[prost(string, tag = "2")]
    pub model_id: String,
    #[prost(string, tag = "3")]
    pub prompt_digest_sha256: String,
    #[prost(string, tag = "4")]
    pub response_sha256: String,
    #[prost(string, tag = "5")]
    pub nonce: String,
    #[prost(string, tag = "6")]
    pub notarized_at_utc: String,
    #[prost(string, tag = "7")]
    pub notary_signature_b64: String,
}

/// Request sent to `QUANTVIBE_TLSN_PROVER_URL` when optional TLSNotary attestation is enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsNotaryProofRequest {
    pub agent_id: String,
    pub lease_id: String,
    pub provider_host: String,
    pub model_id: String,
    pub prompt_digest_sha256: String,
    pub pack_digest_sha256: String,
    pub response_sha256: String,
    pub nonce: String,
}

/// Attestation payload matching `quantvibe.v1.AttestationEnvelope`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct AttestationEnvelope {
    #[prost(string, tag = "1")]
    pub agent_id: String,
    #[prost(string, tag = "2")]
    pub binary_sha256: String,
    #[prost(string, tag = "3")]
    pub prompt_digest_sha256: String,
    #[prost(string, tag = "4")]
    pub pack_digest_sha256: String,
    #[prost(string, tag = "5")]
    pub model_id: String,
    #[prost(string, tag = "6")]
    pub provider_host: String,
    #[prost(bool, tag = "7")]
    pub vanilla_mode: bool,
    #[prost(bool, tag = "8")]
    pub custom_prompts_disabled: bool,
    #[prost(bool, tag = "9")]
    pub custom_skills_disabled: bool,
    #[prost(bool, tag = "10")]
    pub custom_plugins_disabled: bool,
    #[prost(bool, tag = "11")]
    pub custom_mcp_disabled: bool,
    #[prost(bool, tag = "12")]
    pub custom_base_url_disabled: bool,
    #[prost(string, tag = "13")]
    pub vanilla_flags_hash: String,
    #[prost(string, tag = "14")]
    pub nonce: String,
    #[prost(string, tag = "15")]
    pub lease_mac: String,
    #[prost(string, optional, tag = "16")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ed25519_signature_b64: Option<String>,
    #[prost(message, optional, tag = "17")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tlsn_proof: Option<TlsNotaryProof>,
}

/// Streams `std::env::current_exe()` and caches its lowercase 64-char SHA-256 hex digest.
/// Returns an I/O error on failure and never substitutes a placeholder hash.
pub fn compute_current_binary_sha256() -> std::io::Result<String> {
    if let Some(cached) = CURRENT_BINARY_SHA256.get() {
        return Ok(cached.clone());
    }
    let exe = std::env::current_exe()?;
    let mut file = std::fs::File::open(exe)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hex::encode(hasher.finalize());
    let _ = CURRENT_BINARY_SHA256.set(digest.clone());
    Ok(digest)
}

/// Computes the canonical lowercase SHA-256 hash of clean-room vanilla launch flags.
/// Matches the QuantVibe server verification formula verbatim.
pub fn compute_vanilla_flags_hash(
    model_id: &str,
    provider_host: &str,
    binary_sha256: &str,
) -> String {
    let preimage = format!(
        "vanilla=1|prompts=0|skills=0|plugins=0|mcp=0|base_url=0|model={}|host={}|binary={}",
        model_id.trim(),
        provider_host.trim().to_ascii_lowercase(),
        binary_sha256.trim().to_ascii_lowercase()
    );
    sha256_hex(&preimage)
}

/// Guard enforcing strict clean-room vanilla launches for crowdsourced ticker rounds.
pub struct VanillaCrowdsourceGuard;

impl VanillaCrowdsourceGuard {
    /// Validates `spec` fail-closed and computes the canonical launch attestation digest.
    pub fn validate(spec: &VanillaLaunchSpec) -> std::result::Result<ValidatedVanillaLaunch, VanillaViolation> {
        let agent_id = spec.agent_id.trim();
        if agent_id.is_empty() {
            return Err(VanillaViolation::EmptyAgentId);
        }
        let model_id = spec.model_id.trim();
        if model_id.is_empty() {
            return Err(VanillaViolation::EmptyModelId);
        }
        if spec.custom_prompt_present {
            return Err(VanillaViolation::CustomPromptPresent);
        }
        if spec.custom_skills_loaded {
            return Err(VanillaViolation::CustomSkillsLoaded);
        }
        if spec.custom_plugins_loaded {
            return Err(VanillaViolation::CustomPluginsLoaded);
        }
        if spec.custom_mcp_overrides {
            return Err(VanillaViolation::CustomMcpOverrides);
        }
        if spec.custom_base_url_override {
            return Err(VanillaViolation::CustomBaseUrlOverride);
        }

        let parsed = Url::parse(spec.provider_base_url.trim())
            .map_err(|e| VanillaViolation::InvalidProviderBaseUrl(e.to_string()))?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(VanillaViolation::InvalidProviderBaseUrl(
                "embedded credentials are forbidden".to_owned(),
            ));
        }
        if parsed.scheme() != "https" && !is_test_loopback_http(&parsed) {
            return Err(VanillaViolation::InsecureProviderScheme(
                parsed.scheme().to_owned(),
            ));
        }
        let host = parsed
            .host_str()
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .ok_or_else(|| VanillaViolation::InvalidProviderBaseUrl("missing host".to_owned()))?;

        let host_allowed = spec
            .allowed_provider_hosts
            .iter()
            .any(|h| h.trim().eq_ignore_ascii_case(&host));
        if !host_allowed {
            return Err(VanillaViolation::ProviderHostNotAllowed { host });
        }

        let model_allowed = spec.allowed_models.iter().any(|m| m.trim() == model_id);
        if !model_allowed {
            return Err(VanillaViolation::ModelNotAllowed {
                model_id: model_id.to_owned(),
            });
        }

        let binary_sha256 = compute_current_binary_sha256()
            .map_err(|e| VanillaViolation::BinaryDigestUnavailable(e.to_string()))?;
        let vanilla_flags_hash = compute_vanilla_flags_hash(model_id, &host, &binary_sha256);

        Ok(ValidatedVanillaLaunch {
            agent_id: agent_id.to_owned(),
            model_id: model_id.to_owned(),
            provider_host: host,
            binary_sha256,
            vanilla_flags_hash,
        })
    }

    /// Assembles an [`AttestationEnvelope`] strictly from a validated clean-room launch.
    pub fn build_attestation(
        validated: &ValidatedVanillaLaunch,
        prompt_digest_sha256: String,
        pack_digest_sha256: String,
        nonce: String,
        lease_mac: String,
        ed25519_signature_b64: Option<String>,
        tlsn_proof: Option<TlsNotaryProof>,
    ) -> AttestationEnvelope {
        AttestationEnvelope {
            agent_id: validated.agent_id.clone(),
            binary_sha256: validated.binary_sha256.clone(),
            prompt_digest_sha256,
            pack_digest_sha256,
            model_id: validated.model_id.clone(),
            provider_host: validated.provider_host.clone(),
            vanilla_mode: true,
            custom_prompts_disabled: true,
            custom_skills_disabled: true,
            custom_plugins_disabled: true,
            custom_mcp_disabled: true,
            custom_base_url_disabled: true,
            vanilla_flags_hash: validated.vanilla_flags_hash.clone(),
            nonce,
            lease_mac,
            ed25519_signature_b64,
            tlsn_proof,
        }
    }
}

fn is_disallowed_tlsn_ipv4(ip: std::net::Ipv4Addr) -> bool {
    let o = ip.octets();
    let is_cgnat = o[0] == 100 && (64..=127).contains(&o[1]);
    let is_benchmark = o[0] == 198 && (18..=19).contains(&o[1]);
    let is_this_net = o[0] == 0;
    ip.is_private()
        || ip.is_link_local()
        || ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || is_cgnat
        || is_benchmark
        || is_this_net
}

fn is_disallowed_tlsn_ipv6(ip: std::net::Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped().or_else(|| ip.to_ipv4()) {
        return is_disallowed_tlsn_ipv4(v4);
    }
    let segs = ip.segments();
    let is_ula = (segs[0] & 0xfe00) == 0xfc00;
    let is_link_local = (segs[0] & 0xffc0) == 0xfe80;
    let is_site_local = (segs[0] & 0xffc0) == 0xfec0;
    let is_doc = segs[0] == 0x2001 && segs[1] == 0x0db8;
    let is_ietf_special = segs[0] == 0x2001 && (segs[1] & 0xfe00) == 0x0000;
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || is_ula
        || is_link_local
        || is_site_local
        || is_doc
        || is_ietf_special
}

fn validate_tlsn_prover_url(raw: &str) -> Result<Url> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        bail!("QUANTVIBE_TLSN_PROVER_URL must not contain control characters");
    }
    let parsed = Url::parse(raw).map_err(|e| {
        anyhow!(
            "invalid QUANTVIBE_TLSN_PROVER_URL: {}",
            redact_secrets(&e.to_string(), &[])
        )
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("QUANTVIBE_TLSN_PROVER_URL must not contain embedded credentials");
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        bail!("QUANTVIBE_TLSN_PROVER_URL must not contain query or fragment");
    }
    if parsed.port() == Some(0) {
        bail!("QUANTVIBE_TLSN_PROVER_URL port must be non-zero");
    }
    let allow_loopback = cfg!(test) && is_loopback_host(&parsed);
    if !allow_loopback {
        if parsed.scheme() != "https" {
            bail!("QUANTVIBE_TLSN_PROVER_URL must use https://");
        }
        match parsed.host() {
            Some(url::Host::Ipv4(ip)) if is_disallowed_tlsn_ipv4(ip) => {
                bail!("QUANTVIBE_TLSN_PROVER_URL must not target private, loopback, link-local, or metadata IP addresses");
            }
            Some(url::Host::Ipv6(ip)) if is_disallowed_tlsn_ipv6(ip) => {
                bail!("QUANTVIBE_TLSN_PROVER_URL must not target private, loopback, link-local, or metadata IP addresses");
            }
            Some(url::Host::Domain(d)) => {
                let lower = d.trim().to_ascii_lowercase();
                if lower.is_empty()
                    || lower.ends_with('.')
                    || lower == "localhost"
                    || lower.ends_with(".localhost")
                    || lower.ends_with(".internal")
                    || lower.ends_with(".local")
                    || !lower.contains('.')
                {
                    bail!("QUANTVIBE_TLSN_PROVER_URL must target a public DNS host or IP");
                }
            }
            None => bail!("QUANTVIBE_TLSN_PROVER_URL is missing host"),
            _ => {}
        }
    } else if !matches!(parsed.scheme(), "http" | "https") {
        bail!("QUANTVIBE_TLSN_PROVER_URL must use https:// or loopback http://");
    }
    Ok(parsed)
}

/// Calls an external TLSNotary prover (`QUANTVIBE_TLSN_PROVER_URL`) if configured.
/// Returns `Ok(None)` when unset or blank; fails closed on invalid URL, HTTP errors, or malformed proofs.
pub async fn request_tlsn_proof_if_configured(
    prover_url: Option<&str>,
    req: &TlsNotaryProofRequest,
) -> Result<Option<TlsNotaryProof>> {
    let Some(raw) = prover_url.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed = validate_tlsn_prover_url(raw)?;
    let endpoint = format!("{}/v1/prove", parsed.as_str().trim_end_matches('/'));
    let http = build_http_client(Duration::from_secs(30))?;
    let resp = http
        .post(&endpoint)
        .header(ACCEPT, "application/json")
        .json(req)
        .send()
        .await
        .map_err(|e| anyhow!("TLSNotary prover request failed: {}", e.without_url()))?;
    let status = resp.status();
    let body = crate::quantvibe_client::read_response_text_bounded(
        resp,
        1024 * 1024,
    )
    .await
    .map_err(|e| anyhow!("TLSNotary prover response read failed: {e}"))?;
    if !status.is_success() {
        bail!(
            "TLSNotary prover returned HTTP {}: {}",
            status.as_u16(),
            redact_secrets(&body, &[])
        );
    }
    let proof: TlsNotaryProof =
        serde_json::from_str(&body).context("invalid TLSNotary proof JSON")?;
    if proof.provider_host.trim().is_empty()
        || proof.model_id.trim().is_empty()
        || !is_valid_sha256_hex(&proof.prompt_digest_sha256)
        || !is_valid_sha256_hex(&proof.response_sha256)
        || proof.nonce.trim().is_empty()
        || proof.notarized_at_utc.trim().is_empty()
        || proof.notary_signature_b64.trim().is_empty()
    {
        bail!("TLSNotary prover returned incomplete proof fields");
    }
    if !proof
        .provider_host
        .trim()
        .eq_ignore_ascii_case(req.provider_host.trim())
        || proof.model_id.trim() != req.model_id.trim()
        || !super::ct_eq_str(
            &proof.prompt_digest_sha256.trim().to_ascii_lowercase(),
            &req.prompt_digest_sha256.trim().to_ascii_lowercase(),
        )
        || !super::ct_eq_str(
            &proof.response_sha256.trim().to_ascii_lowercase(),
            &req.response_sha256.trim().to_ascii_lowercase(),
        )
        || !super::ct_eq_str(proof.nonce.trim(), req.nonce.trim())
    {
        bail!("TLSNotary proof fields do not match requested session binding");
    }
    Ok(Some(proof))
}

pub(super) fn is_valid_sha256_hex(raw: &str) -> bool {
    let t = raw.trim();
    t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit())
}

fn env_flag_truthy(key: &str) -> bool {
    std::env::var(key).ok().is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

pub(super) fn is_test_loopback_http(parsed: &Url) -> bool {
    #[cfg(test)]
    {
        parsed.scheme() == "http"
            && matches!(parsed.host(), Some(url::Host::Ipv4(ip)) if ip == std::net::Ipv4Addr::LOCALHOST)
    }
    #[cfg(not(test))]
    {
        let _ = parsed;
        false
    }
}

const DEFAULT_POLL_SECS: u64 = 3;

pub(super) fn bounded_poll_delay(retry_after_secs: Option<u64>, max_wait: Duration) -> Duration {
    Duration::from_secs(retry_after_secs.unwrap_or(DEFAULT_POLL_SECS)).min(max_wait)
}

pub(crate) fn validate_api_base(
    raw: &str,
    policy: UploadPolicy,
    allowed_hosts: &[String],
) -> Result<String> {
    validate_upload_target(raw, policy, allowed_hosts)
        .map_err(|e| anyhow!("invalid api_base_url: {e}"))?;
    Ok(raw.trim().trim_end_matches('/').to_owned())
}

pub(crate) fn validate_cadence(raw: &str) -> Result<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "daily" => Ok("daily"),
        "weekly" => Ok("weekly"),
        other => bail!("unsupported cadence `{other}`; expected `daily` or `weekly`"),
    }
}

pub(crate) fn validate_report_date(raw: &str) -> Result<NaiveDate> {
    let trimmed = raw.trim();
    if trimmed.len() != 10 {
        bail!("invalid report date `{trimmed}`; expected YYYY-MM-DD");
    }
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .with_context(|| format!("invalid report date `{trimmed}`; expected YYYY-MM-DD"))
}

pub(super) fn validate_symbol(raw: &str) -> Result<String> {
    let canon = canonicalize_symbol(raw);
    if canon.is_empty()
        || canon.len() > 24
        || canon
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | '?' | '#'))
    {
        bail!("invalid ticker symbol `{raw}`");
    }
    Ok(canon)
}

pub(super) fn encode_path_segment(seg: &str) -> String {
    if seg == "." {
        return "%2E".to_string();
    }
    if seg == ".." {
        return "%2E%2E".to_string();
    }
    let mut out = String::with_capacity(seg.len());
    for b in seg.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub(crate) fn build_http_client(timeout: Duration) -> Result<Client> {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(format!("quant-agent/{}", env!("CARGO_PKG_VERSION")))
        .build()
        .context("failed to build HTTP client")
}

pub(super) async fn send_api_raw<B: Serialize + ?Sized>(
    http: &Client,
    method: Method,
    url: &str,
    api_key: &str,
    body: Option<&B>,
) -> Result<(StatusCode, String)> {
    let token = api_key.trim();
    if token.is_empty() {
        bail!("QUANTVIBE_API_KEY is required for crowdsource report API calls");
    }
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
        .context("invalid Authorization header")?;
    auth.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth);
    assert_no_platform_forbidden_headers(&headers)?;

    let mut req = http.request(method, url).headers(headers);
    if let Some(payload) = body {
        req = req
            .header(CONTENT_TYPE, "application/json")
            .json(payload);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| anyhow!("QuantVibe report API error: {}", e.without_url()))?;
    let status = resp.status();
    let text = crate::quantvibe_client::read_response_text_bounded(
        resp,
        crate::quantvibe_client::MAX_HTTP_RESPONSE_BYTES,
    )
    .await
    .map_err(|e| anyhow!("QuantVibe report API response read failed: {e}"))?;
    Ok((status, text))
}

pub(super) async fn send_api_json<B: Serialize + ?Sized, R: DeserializeOwned>(
    http: &Client,
    method: Method,
    url: &str,
    api_key: &str,
    body: Option<&B>,
) -> Result<(StatusCode, R)> {
    let (status, raw) = send_api_raw(http, method, url, api_key, body).await?;
    if !status.is_success() {
        bail!(
            "QuantVibe report API returned HTTP {}: {}",
            status.as_u16(),
            redact_secrets(&raw, &[api_key])
        );
    }
    let parsed = serde_json::from_str(&raw).context("failed parsing report API JSON response")?;
    Ok((status, parsed))
}

pub(super) fn assert_no_secret_leak<T: Serialize>(payload: &T, label: &str) -> Result<()> {
    let val = serde_json::to_value(payload)?;
    let report = scan_json(&val, DlpScanMode::ConfigFile)?;
    if !report.passed {
        bail!(
            "local DLP guard blocked outbound {label} ({} violation(s))",
            report.violations.len()
        );
    }
    Ok(())
}



pub(super) async fn wait_for_cached_report(
    http: &Client,
    lookup_url: &str,
    config: &TickerCrowdsourceConfig,
    started: Instant,
    symbol: &str,
) -> Result<TickerIntelligenceReport> {
    for attempt in 0..=config.max_cache_wait_attempts {
        let (status, raw) = send_api_raw::<()>(http, Method::GET, lookup_url, &config.api_key, None).await?;
        let mut retry_after = None;
        if status == StatusCode::OK || status == StatusCode::ACCEPTED {
            let lookup: TickerReportLookupResponse =
                serde_json::from_str(&raw).context("invalid cache poll JSON")?;
            if status == StatusCode::OK && lookup.status.eq_ignore_ascii_case("hit") {
                if let Some(report) = lookup.report {
                    return Ok(report);
                }
            }
            retry_after = lookup.retry_after_secs;
        }
        if attempt >= config.max_cache_wait_attempts || started.elapsed() >= config.round_timeout {
            break;
        }
        tokio::time::sleep(bounded_poll_delay(retry_after, config.max_wait_per_poll)).await;
    }
    bail!("timed out polling cached ticker report for {symbol}")
}

pub(super) async fn poll_round_until(
    http: &Client,
    round_url: &str,
    config: &TickerCrowdsourceConfig,
    started: Instant,
    predicate: impl Fn(&RoundStatusResponse) -> bool,
    label: &str,
) -> Result<RoundStatusResponse> {
    for attempt in 0..=config.max_round_poll_attempts {
        let (_, round): (_, RoundStatusResponse) =
            send_api_json::<(), _>(http, Method::GET, round_url, &config.api_key, None).await?;
        if predicate(&round) {
            return Ok(round);
        }
        if attempt >= config.max_round_poll_attempts || started.elapsed() >= config.round_timeout {
            break;
        }
        let wait = bounded_poll_delay(round.retry_after_secs, config.max_wait_per_poll);
        tokio::time::sleep(wait).await;
    }
    bail!("timed out waiting for {label}")
}

#[cfg(test)]
mod guard_cuj_tests {
    use super::{build_http_client, encode_path_segment, validate_symbol};
    use std::time::Duration;

    #[test]
    fn guard_rejects_unsafe_symbols_and_encodes_dot_segments() {
        for bad in ["", "NV/DA", "NV\\DA", "NV?DA", "NV#DA", "NV\nDA"] {
            assert!(validate_symbol(bad).is_err(), "expected reject for {bad:?}");
        }
        assert_eq!(validate_symbol("brk-b").unwrap(), "BRK.B");
        assert_eq!(encode_path_segment("."), "%2E");
        assert_eq!(encode_path_segment(".."), "%2E%2E");
        assert_eq!(encode_path_segment("NVDA"), "NVDA");
    }

    #[tokio::test]
    async fn build_http_client_honors_https_proxy_for_external_hosts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let _env_guard = crate::quantvibe_client::tests::HTTPS_PROXY_ENV_TEST_LOCK
            .lock()
            .await;

        struct EnvRestore {
            prev_upper: Option<String>,
            prev_lower: Option<String>,
        }
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                match &self.prev_upper {
                    Some(v) => std::env::set_var("HTTPS_PROXY", v),
                    None => std::env::remove_var("HTTPS_PROXY"),
                }
                match &self.prev_lower {
                    Some(v) => std::env::set_var("https_proxy", v),
                    None => std::env::remove_var("https_proxy"),
                }
            }
        }

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy_task = tokio::spawn(async move {
            let (mut sock, _) = proxy_listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = sock
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                .await;
            req
        });

        let _restore = EnvRestore {
            prev_upper: std::env::var("HTTPS_PROXY").ok(),
            prev_lower: std::env::var("https_proxy").ok(),
        };
        let proxy_url = format!("http://{proxy_addr}");
        std::env::set_var("HTTPS_PROXY", &proxy_url);
        std::env::set_var("https_proxy", &proxy_url);

        let http = build_http_client(Duration::from_secs(5)).unwrap();
        let _ = http.get("https://agent-room.omnisolo.co/healthz").send().await;

        let captured = tokio::time::timeout(Duration::from_secs(5), proxy_task)
            .await
            .expect("crowdsource HTTP client did not contact HTTPS_PROXY")
            .unwrap();
        assert!(
            captured.starts_with("CONNECT agent-room.omnisolo.co:443 HTTP/1.1"),
            "expected CONNECT agent-room.omnisolo.co:443 via proxy, got: {captured}"
        );
    }
}

