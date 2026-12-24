//! Two-layer personalized + crowdsourced ticker intelligence report runner.
//!
//! - Layer 2 (shared, strict vanilla clean-room): cache-first lookup, lease claim with
//!   prompt/pack SHA-256 verification, anti-spoofing [`VanillaCrowdsourceGuard`], independent
//!   research via [`TickerResearchBackend`], bounded `agent-swarm-room` peer discussion,
//!   deterministic cross-agent fact-checking, and consensus publication.
//! - Layer 1 (strictly local-only): combines the system macro report, Layer 2 consensus reports,
//!   and local portfolio holdings/fills into private `0600` `.json` + `.md` artifacts under
//!   `{state_dir}/reports/{cadence}/`.

#[path = "crowdsource_report_backends.rs"]
pub(crate) mod backends;
#[path = "crowdsource_report_cli.rs"]
mod cli;
#[path = "crowdsource_report_consensus.rs"]
mod consensus;
#[path = "crowdsource_report_guard.rs"]
mod guard;
#[path = "crowdsource_report_local.rs"]
mod local;

pub use backends::{
    CachedTickerReport, ClaimTickerReportResponse, ContributeTickerReportRequest,
    DeterministicPackBackend, FactCheckItem, FactCheckSubmitRequest, FactCheckSubmitResponse,
    GroundingAudit, GroundingMismatch, KeyClaim, OpenAiVanillaBackend, PeerFactCheckItem,
    PeerSubmission, PendingConsensusInvitation, PendingJoinOutcome, ReportKeyClaim, ReportSource,
    RoundDiscrepancy, RoundStatusResponse, SubmissionDiscrepancy, TickerClaimRequest,
    TickerClaimResponse, TickerContributeRequest, TickerFactCheckRequest, TickerIntelligenceReport,
    TickerReportLookupResponse, TickerResearchBackend, TickerResearchInput, TickerResearchOutput,
    TickerSubmissionRequest,
};
pub use cli::{encode_report_yaml, handle_report, list_local_reports, ReportArgs};
pub use consensus::fact_check_discrepancies;
pub use guard::{
    compute_current_binary_sha256, compute_vanilla_flags_hash, request_tlsn_proof_if_configured,
    AttestationEnvelope, TlsNotaryProof, TlsNotaryProofRequest, ValidatedVanillaLaunch,
    VanillaCrowdsourceGuard, VanillaLaunchSpec, VanillaViolation,
};
pub use local::{
    fetch_system_macro_report, load_local_portfolio_snapshot, resolve_reports_state_dir,
    run_personalized_portfolio_layer1, HoldingConsensusComparison, Layer1ReportInput,
    Layer1ReportResult, LocalFillReviewStats, LocalFillSummary, LocalHolding, LocalPortfolioReport,
    LocalPortfolioSnapshot, LocalReportEntry, MacroReportSummary, PersonalizedPortfolioReport,
    PortfolioSummaryMetrics, SavedLocalReportPaths, WatchlistTickerSummary,
};

use backends::{extract_ground_truth_metrics, normalize_stance, PendingInvitationsResponse};
use consensus::{merge_consensus_report, post_room_discussion_turns};
use guard::{
    assert_no_secret_leak, bounded_poll_delay, encode_path_segment, is_valid_sha256_hex,
    poll_round_until, send_api_json, send_api_raw, validate_symbol, wait_for_cached_report,
};
pub(crate) use guard::{
    build_http_client, validate_api_base, validate_cadence, validate_report_date,
};

use crate::config::UploadPolicy;
use crate::deep_analysis_worker::sha256_hex;
use crate::dlp::redact_secrets;
use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt;
use std::time::{Duration, Instant};
use subtle::ConstantTimeEq;
use url::form_urlencoded;

const DEFAULT_MAX_WAIT_PER_POLL_SECS: u64 = 15;
const DEFAULT_MAX_CACHE_WAIT_ATTEMPTS: usize = 12;
const DEFAULT_MAX_ROUND_POLL_ATTEMPTS: usize = 30;
const DEFAULT_ROUND_TIMEOUT_SECS: u64 = 180;
const DEFAULT_INITIATOR_FALLBACK_SECS: u64 = 45;
// ---------------------------------------------------------------------------
// 1. Deterministic + random cron jitter
// ---------------------------------------------------------------------------

/// Computes deterministic-bucket + random-spread report scheduling jitter (seconds)
/// using caller-supplied `entropy` for reproducible assertions.
pub fn compute_report_jitter_secs_with_entropy(
    agent_id: &str,
    cadence: &str,
    report_date: &str,
    window_secs: u64,
    random_spread_secs: u64,
    entropy: u64,
) -> u64 {
    let bucket = if window_secs == 0 {
        0
    } else {
        let preimage = format!("{agent_id}|{cadence}|{report_date}");
        let digest = Sha256::digest(preimage.as_bytes());
        let raw = u64::from_be_bytes([
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        ]);
        raw % window_secs
    };
    let spread = if random_spread_secs == 0 {
        0
    } else if random_spread_secs == u64::MAX {
        entropy
    } else {
        entropy % (random_spread_secs + 1)
    };
    bucket.saturating_add(spread)
}

/// Computes deterministic-bucket + random-spread report scheduling jitter (seconds).
///
/// The bucket is derived from the first 8 big-endian bytes of
/// `SHA-256("{agent_id}|{cadence}|{report_date}") % window_secs` (0 if `window_secs == 0`).
/// The random spread uses the first 8 big-endian bytes of a fresh UUIDv4 modulo
/// `random_spread_secs + 1` (0 if `random_spread_secs == 0`).
pub fn compute_report_jitter_secs(
    agent_id: &str,
    cadence: &str,
    report_date: &str,
    window_secs: u64,
    random_spread_secs: u64,
) -> u64 {
    let bytes = *uuid::Uuid::new_v4().as_bytes();
    let entropy = u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    compute_report_jitter_secs_with_entropy(
        agent_id,
        cadence,
        report_date,
        window_secs,
        random_spread_secs,
        entropy,
    )
}

// ---------------------------------------------------------------------------
// 5. Layer 2 runner & pending-invitation poller
// ---------------------------------------------------------------------------

/// Runtime options controlling [`run_ticker_crowdsource_layer2`] and invitation joining.
#[derive(Clone)]
pub struct TickerCrowdsourceConfig {
    pub api_base_url: String,
    pub api_key: String,
    pub upload_policy: UploadPolicy,
    pub allowed_upload_hosts: Vec<String>,
    pub vanilla_crowdsource: bool,
    pub launch_spec: VanillaLaunchSpec,
    pub agent_room_url: Option<String>,
    pub agent_room_api_key: Option<String>,
    pub agent_room_id: Option<String>,
    pub tlsn_prover_url: Option<String>,
    pub max_wait_per_poll: Duration,
    pub max_cache_wait_attempts: usize,
    pub max_round_poll_attempts: usize,
    pub round_timeout: Duration,
    pub initiator_fallback_after: Duration,
    pub max_pending_invitations: usize,
}

impl TickerCrowdsourceConfig {
    pub fn new(
        api_base_url: impl Into<String>,
        api_key: impl Into<String>,
        vanilla_crowdsource: bool,
        launch_spec: VanillaLaunchSpec,
    ) -> Self {
        Self {
            api_base_url: api_base_url.into(),
            api_key: api_key.into(),
            upload_policy: UploadPolicy::Allowlist,
            allowed_upload_hosts: Vec::new(),
            vanilla_crowdsource,
            launch_spec,
            agent_room_url: None,
            agent_room_api_key: None,
            agent_room_id: None,
            tlsn_prover_url: std::env::var("QUANTVIBE_TLSN_PROVER_URL")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty()),
            max_wait_per_poll: Duration::from_secs(DEFAULT_MAX_WAIT_PER_POLL_SECS),
            max_cache_wait_attempts: DEFAULT_MAX_CACHE_WAIT_ATTEMPTS,
            max_round_poll_attempts: DEFAULT_MAX_ROUND_POLL_ATTEMPTS,
            round_timeout: Duration::from_secs(DEFAULT_ROUND_TIMEOUT_SECS),
            initiator_fallback_after: Duration::from_secs(DEFAULT_INITIATOR_FALLBACK_SECS),
            max_pending_invitations: 10,
        }
    }
}

/// Outcome of executing Layer 2 crowdsourced intelligence retrieval/consensus for one ticker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Layer2TickerReportResult {
    pub report: CachedTickerReport,
    pub from_cache: bool,
    pub lease_id: Option<String>,
    pub role: Option<String>,
    pub room_turns_posted: usize,
    pub fact_checks_submitted: usize,
    pub published_by_self: bool,
}

/// Read-only cache lookup (`GET /api/v1/reports/tickers/{symbol}?cadence=...&date=...`).
pub async fn lookup_cached_ticker_report(
    api_base_url: &str,
    api_key: &str,
    upload_policy: UploadPolicy,
    allowed_upload_hosts: &[String],
    symbol: &str,
    cadence: &str,
    report_date: &str,
) -> Result<(StatusCode, TickerReportLookupResponse)> {
    let base = validate_api_base(api_base_url, upload_policy, allowed_upload_hosts)?;
    let sym = validate_symbol(symbol)?;
    let cad = validate_cadence(cadence)?;
    validate_report_date(report_date)?;
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("cadence", cad)
        .append_pair("date", report_date)
        .finish();
    let url = format!(
        "{base}/api/v1/reports/tickers/{}?{query}",
        encode_path_segment(&sym)
    );
    let http = build_http_client(Duration::from_secs(30))?;
    send_api_json::<(), _>(&http, Method::GET, &url, api_key, None).await
}

/// Executes the 7-step cache-first crowdsourced per-ticker report workflow.
pub async fn run_ticker_crowdsource_layer2(
    config: &TickerCrowdsourceConfig,
    symbol: &str,
    cadence: &str,
    report_date: &str,
    backend: &dyn TickerResearchBackend,
) -> Result<Layer2TickerReportResult> {
    let base = validate_api_base(
        &config.api_base_url,
        config.upload_policy,
        &config.allowed_upload_hosts,
    )?;
    let sym = validate_symbol(symbol)?;
    let cad = validate_cadence(cadence)?;
    validate_report_date(report_date)?;
    let agent_id = config.launch_spec.agent_id.trim();
    if agent_id.is_empty() {
        bail!("agent_id must not be empty");
    }
    let http = build_http_client(Duration::from_secs(30))?;
    let started = Instant::now();
    let sym_seg = encode_path_segment(&sym);
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("cadence", cad)
        .append_pair("date", report_date)
        .finish();
    let lookup_url = format!("{base}/api/v1/reports/tickers/{sym_seg}?{query}");

    // Step 1: cache-first lookup (and bounded wait when in_flight and room is full).
    for attempt in 0..=config.max_cache_wait_attempts {
        let (status, raw) =
            send_api_raw::<()>(&http, Method::GET, &lookup_url, &config.api_key, None).await?;
        if status == StatusCode::NOT_FOUND {
            break;
        }
        if status == StatusCode::OK {
            let lookup: TickerReportLookupResponse =
                serde_json::from_str(&raw).context("invalid ticker report lookup JSON")?;
            if lookup.status.eq_ignore_ascii_case("hit") {
                if let Some(report) = lookup.report {
                    return Ok(cache_hit_result(report));
                }
                bail!("ticker report lookup returned status=hit without report body");
            }
            if lookup.status.eq_ignore_ascii_case("miss") || lookup.can_join_consensus {
                break;
            }
        } else if status == StatusCode::ACCEPTED {
            let lookup: TickerReportLookupResponse =
                serde_json::from_str(&raw).context("invalid in_flight lookup JSON")?;
            if lookup.status.eq_ignore_ascii_case("in_flight") && lookup.can_join_consensus {
                break;
            }
            if attempt >= config.max_cache_wait_attempts
                || started.elapsed() >= config.round_timeout
            {
                bail!("timed out waiting for in-flight ticker report for {sym}");
            }
            let wait = bounded_poll_delay(lookup.retry_after_secs, config.max_wait_per_poll);
            tokio::time::sleep(wait).await;
            continue;
        } else {
            bail!(
                "ticker report lookup returned HTTP {}: {}",
                status.as_u16(),
                redact_secrets(&raw, &[&config.api_key])
            );
        }
        break;
    }

    if !config.vanilla_crowdsource {
        bail!("--vanilla-crowdsource is required to claim or contribute to Layer 2 ticker rounds");
    }

    // Step 2: claim a consensus lease (409 falls back to polling cache).
    let claim_url = format!("{base}/api/v1/reports/tickers/{sym_seg}/claim");
    let claim_body = TickerClaimRequest {
        agent_id: agent_id.to_owned(),
        cadence: cad.to_owned(),
        report_date: report_date.to_owned(),
    };
    let (claim_status, claim_raw) = send_api_raw(
        &http,
        Method::POST,
        &claim_url,
        &config.api_key,
        Some(&claim_body),
    )
    .await?;
    if claim_status == StatusCode::CONFLICT {
        let report = wait_for_cached_report(&http, &lookup_url, config, started, &sym).await?;
        return Ok(cache_hit_result(report));
    }
    if !claim_status.is_success() {
        bail!(
            "claim ticker report returned HTTP {}: {}",
            claim_status.as_u16(),
            redact_secrets(&claim_raw, &[&config.api_key])
        );
    }
    let claim: ClaimTickerReportResponse =
        serde_json::from_str(&claim_raw).context("invalid claim response JSON")?;
    if claim.lease_id.trim().is_empty()
        || claim.nonce.trim().is_empty()
        || claim.lease_mac.trim().is_empty()
    {
        bail!("claim response missing lease_id, nonce, or lease_mac");
    }
    let expected_pack_digest = claim.pack_digest_sha256.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex(&expected_pack_digest) {
        bail!("claim response contains invalid pack_digest_sha256");
    }
    let actual_pack_digest = sha256_hex(&claim.ground_truth_pack_json);
    if !ct_eq_str(&actual_pack_digest, &expected_pack_digest) {
        bail!("ground_truth_pack SHA-256 mismatch; refusing tampered claim");
    }
    let expected_prompt_digest = claim.prompt_digest_sha256.trim().to_ascii_lowercase();
    if !is_valid_sha256_hex(&expected_prompt_digest) {
        bail!("claim response contains invalid prompt_digest_sha256");
    }
    let actual_prompt_digest = sha256_hex(&claim.official_prompt_template);
    if !ct_eq_str(&actual_prompt_digest, &expected_prompt_digest) {
        bail!("official_prompt_template SHA-256 mismatch; refusing tampered claim");
    }

    // Step 3: enforce strict VanillaCrowdsourceGuard using claim allowlists, then research.
    let mut spec = config.launch_spec.clone();
    spec.allowed_models = claim.allowed_models.clone();
    spec.allowed_provider_hosts = claim.allowed_provider_hosts.clone();
    if spec.custom_base_url_override
        && guard::is_allowlisted_provider_base_url(
            &spec.provider_base_url,
            &spec.allowed_provider_hosts,
        )
    {
        spec.custom_base_url_override = false;
    }
    let validated = VanillaCrowdsourceGuard::validate(&spec)
        .map_err(|v| anyhow!("vanilla crowdsource guard rejected launch: {v}"))?;

    let pack_json = claim.ground_truth_pack_json.clone();
    let pack_value = claim.ground_truth_pack_value();
    let research_input = TickerResearchInput {
        symbol: sym.clone(),
        cadence: cad.to_owned(),
        report_date: report_date.to_owned(),
        official_prompt_template: claim.official_prompt_template.clone(),
        ground_truth_pack: pack_value.clone(),
        ground_truth_pack_json: pack_json,
    };
    let output = backend.research(&research_input).await?;
    if !output.confidence.is_finite() {
        bail!("ticker research output confidence must be finite");
    }
    let response_sha256 = sha256_hex(&serde_json::to_string(&output)?);
    let tlsn_proof = request_tlsn_proof_if_configured(
        config.tlsn_prover_url.as_deref(),
        &TlsNotaryProofRequest {
            agent_id: agent_id.to_owned(),
            lease_id: claim.lease_id.clone(),
            provider_host: validated.provider_host.clone(),
            model_id: validated.model_id.clone(),
            prompt_digest_sha256: expected_prompt_digest.clone(),
            pack_digest_sha256: expected_pack_digest.clone(),
            response_sha256,
            nonce: claim.nonce.clone(),
        },
    )
    .await?;
    let attestation = VanillaCrowdsourceGuard::build_attestation(
        &validated,
        expected_prompt_digest,
        expected_pack_digest,
        claim.nonce.clone(),
        claim.lease_mac.clone(),
        None,
        tlsn_proof,
    );

    // Step 4: post independent submission (secret-DLP checked).
    let submission = TickerSubmissionRequest {
        lease_id: claim.lease_id.clone(),
        agent_id: agent_id.to_owned(),
        stance: normalize_stance(&output.stance),
        confidence: output.confidence.clamp(0.0, 1.0),
        headline_en: output.headline_en.clone(),
        headline_zh: output.headline_zh.clone(),
        report_markdown_en: output.report_markdown_en.clone(),
        report_markdown_zh: output.report_markdown_zh.clone(),
        cited_metrics: output.cited_metrics.clone(),
        sources: output.sources.clone(),
        key_claims: output.key_claims.clone(),
        attestation: Some(attestation),
    };
    assert_no_secret_leak(&submission, "ticker submission")?;
    let submit_url = format!("{base}/api/v1/reports/tickers/{sym_seg}/submissions");
    let (sub_status, sub_raw) = send_api_raw(
        &http,
        Method::POST,
        &submit_url,
        &config.api_key,
        Some(&submission),
    )
    .await?;
    if !sub_status.is_success() {
        bail!(
            "submit ticker report returned HTTP {}: {}",
            sub_status.as_u16(),
            redact_secrets(&sub_raw, &[&config.api_key])
        );
    }

    // Step 5: poll round until peer submissions unlock, discussion starts, or finalized.
    let round_query = form_urlencoded::Serializer::new(String::new())
        .append_pair("agent_id", agent_id)
        .finish();
    let round_url = format!(
        "{base}/api/v1/reports/tickers/{sym_seg}/round/{}?{round_query}",
        encode_path_segment(&claim.lease_id)
    );
    let mut round = poll_round_until(
        &http,
        &round_url,
        config,
        started,
        |r| {
            r.peer_submissions_unlocked
                || r.phase.eq_ignore_ascii_case("discussing")
                || r.phase.eq_ignore_ascii_case("finalized")
        },
        "peer submissions unlock",
    )
    .await?;
    let effective_role = round
        .role
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| claim.role.clone());
    if round.phase.eq_ignore_ascii_case("finalized") {
        let report = match round.finalized_report {
            Some(r) => r,
            None => wait_for_cached_report(&http, &lookup_url, config, started, &sym).await?,
        };
        return Ok(Layer2TickerReportResult {
            report,
            from_cache: true,
            lease_id: Some(claim.lease_id),
            role: Some(effective_role),
            room_turns_posted: 0,
            fact_checks_submitted: 0,
            published_by_self: false,
        });
    }

    // Step 6: cross-agent deterministic fact-checking + optional agent-room turns.
    let gt_metrics = extract_ground_truth_metrics(&pack_value);
    let checks = fact_check_discrepancies(
        agent_id,
        &gt_metrics,
        &round.discrepancies,
        &round.peer_submissions,
    );
    let candidate_room_url = first_non_empty(&[
        round.room_url.as_deref(),
        claim.room_url.as_deref(),
        config.agent_room_url.as_deref(),
    ]);
    let room_url = resolve_pinned_room_url(config.agent_room_url.as_deref(), candidate_room_url);
    let room_id = first_non_empty(&[
        round.room_id.as_deref(),
        claim.room_id.as_deref(),
        config.agent_room_id.as_deref(),
    ]);
    let thread_id = first_non_empty(&[round.thread_id.as_deref(), claim.thread_id.as_deref()]);
    let room_key = config
        .agent_room_api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let room_turns_posted = match (room_url, room_key, room_id, thread_id) {
        (Some(u), Some(k), Some(rid), Some(tid)) => {
            post_room_discussion_turns(u, k, rid, tid, agent_id, &sym, &output, &checks).await
        }
        (None, Some(_), Some(_), Some(_)) if candidate_room_url.is_some() => {
            tracing::warn!(
                symbol = %sym,
                "refusing to send agent_room_api_key: server-supplied room_url is missing or does not match configured agent_room_url origin"
            );
            0
        }
        _ => 0,
    };

    let fc_req = FactCheckSubmitRequest {
        lease_id: claim.lease_id.clone(),
        agent_id: agent_id.to_owned(),
        checks: checks.clone(),
        room_thread_id: thread_id.map(str::to_owned),
        room_turns_posted: room_turns_posted as u64,
    };
    let fc_url = format!("{base}/api/v1/reports/tickers/{sym_seg}/fact-check");
    let (_, fc_resp): (_, FactCheckSubmitResponse) =
        send_api_json(&http, Method::POST, &fc_url, &config.api_key, Some(&fc_req)).await?;
    let mut consensus_ready = round.consensus_ready || fc_resp.consensus_ready;
    let mut initiator_deadline_passed =
        round.initiator_deadline_passed || fc_resp.initiator_deadline_passed;
    let is_initiator = effective_role.eq_ignore_ascii_case("initiator");

    // Step 7: publish merged consensus (initiator or fallback past deadline), else poll cache.
    let fallback_started = Instant::now();
    for attempt in 0..=config.max_round_poll_attempts {
        if round.phase.eq_ignore_ascii_case("finalized")
            || fc_resp.phase.eq_ignore_ascii_case("finalized")
        {
            let report = match round.finalized_report {
                Some(r) => r,
                None => wait_for_cached_report(&http, &lookup_url, config, started, &sym).await?,
            };
            return Ok(Layer2TickerReportResult {
                report,
                from_cache: true,
                lease_id: Some(claim.lease_id),
                role: Some(effective_role),
                room_turns_posted,
                fact_checks_submitted: checks.len(),
                published_by_self: false,
            });
        }
        let fallback_elapsed = initiator_fallback_expired(&claim, fallback_started, config);
        if consensus_ready && (is_initiator || initiator_deadline_passed || fallback_elapsed) {
            let merged = merge_consensus_report(
                &claim.lease_id,
                agent_id,
                &sym,
                cad,
                report_date,
                &gt_metrics,
                &output,
                &round.peer_submissions,
                &checks,
            )?;
            assert_no_secret_leak(&merged, "consensus report")?;
            let contrib_url = format!("{base}/api/v1/reports/tickers/{sym_seg}/contribute");
            let (c_status, c_raw) = send_api_raw(
                &http,
                Method::POST,
                &contrib_url,
                &config.api_key,
                Some(&merged),
            )
            .await?;
            if c_status == StatusCode::CONFLICT {
                let report =
                    wait_for_cached_report(&http, &lookup_url, config, started, &sym).await?;
                return Ok(Layer2TickerReportResult {
                    report,
                    from_cache: true,
                    lease_id: Some(claim.lease_id),
                    role: Some(effective_role),
                    room_turns_posted,
                    fact_checks_submitted: checks.len(),
                    published_by_self: false,
                });
            }
            if !c_status.is_success() {
                bail!(
                    "contribute ticker report returned HTTP {}: {}",
                    c_status.as_u16(),
                    redact_secrets(&c_raw, &[&config.api_key])
                );
            }
            let report = decode_contributed_report(&c_raw)?;
            return Ok(Layer2TickerReportResult {
                report,
                from_cache: false,
                lease_id: Some(claim.lease_id),
                role: Some(effective_role),
                room_turns_posted,
                fact_checks_submitted: checks.len(),
                published_by_self: true,
            });
        }
        if !is_initiator {
            let (l_status, l_raw) =
                send_api_raw::<()>(&http, Method::GET, &lookup_url, &config.api_key, None).await?;
            if l_status == StatusCode::OK {
                if let Ok(lookup) = serde_json::from_str::<TickerReportLookupResponse>(&l_raw) {
                    if lookup.status.eq_ignore_ascii_case("hit") {
                        if let Some(report) = lookup.report {
                            return Ok(Layer2TickerReportResult {
                                report,
                                from_cache: true,
                                lease_id: Some(claim.lease_id),
                                role: Some(effective_role),
                                room_turns_posted,
                                fact_checks_submitted: checks.len(),
                                published_by_self: false,
                            });
                        }
                    }
                }
            }
        }
        if attempt >= config.max_round_poll_attempts || started.elapsed() >= config.round_timeout {
            bail!("timed out awaiting consensus publication for {sym}");
        }
        let wait = bounded_poll_delay(round.retry_after_secs, config.max_wait_per_poll);
        tokio::time::sleep(wait).await;
        let (_, mut next_round): (_, RoundStatusResponse) =
            send_api_json::<(), _>(&http, Method::GET, &round_url, &config.api_key, None).await?;
        consensus_ready = consensus_ready || next_round.consensus_ready;
        initiator_deadline_passed =
            initiator_deadline_passed || next_round.initiator_deadline_passed;
        if next_round.peer_submissions.is_empty() {
            next_round.peer_submissions = round.peer_submissions;
        }
        round = next_round;
    }

    bail!("timed out awaiting consensus publication for {sym}")
}

/// Polls pending ticker consensus invitations and joins each eligible solo-user round.
pub async fn poll_and_join_pending_consensus_rounds(
    config: &TickerCrowdsourceConfig,
    backend: &dyn TickerResearchBackend,
) -> Result<Vec<PendingJoinOutcome>> {
    if !config.vanilla_crowdsource {
        bail!("--vanilla-crowdsource is required to join pending consensus rounds");
    }
    let base = validate_api_base(
        &config.api_base_url,
        config.upload_policy,
        &config.allowed_upload_hosts,
    )?;
    let agent_id = config.launch_spec.agent_id.trim();
    if agent_id.is_empty() {
        bail!("agent_id must not be empty");
    }
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("agent_id", agent_id)
        .finish();
    let url = format!("{base}/api/v1/reports/tickers/pending-invitations?{query}");
    let http = build_http_client(Duration::from_secs(30))?;
    let (_, resp): (_, PendingInvitationsResponse) =
        send_api_json::<(), _>(&http, Method::GET, &url, &config.api_key, None).await?;

    let mut outcomes = Vec::new();
    for inv in resp
        .invitations
        .into_iter()
        .filter(|i| i.initiator_agent_id.as_deref().map(str::trim) != Some(agent_id))
        .take(config.max_pending_invitations.max(1))
    {
        let res = run_ticker_crowdsource_layer2(
            config,
            &inv.symbol,
            &inv.cadence,
            &inv.report_date,
            backend,
        )
        .await
        .map_err(|e| redact_secrets(&format!("{e:#}"), &[&config.api_key]));
        outcomes.push(PendingJoinOutcome {
            symbol: inv.symbol,
            cadence: inv.cadence,
            report_date: inv.report_date,
            lease_id: inv.lease_id,
            result: res,
        });
    }
    Ok(outcomes)
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

const MAX_INITIATOR_GRACE_SECS: u64 = 3_600;

/// Pins a server-supplied `room_url` strictly to `configured_room_url`'s origin (scheme/host/port).
/// Returns `None` if `configured_room_url` is missing/invalid, the candidate is missing/invalid,
/// either contains embedded userinfo, or their origins differ.
fn resolve_pinned_room_url<'a>(
    configured_room_url: Option<&str>,
    candidate_room_url: Option<&'a str>,
) -> Option<&'a str> {
    let configured = configured_room_url?.trim();
    if configured.is_empty() {
        return None;
    }
    let candidate = candidate_room_url?.trim();
    if candidate.is_empty() {
        return None;
    }
    let cfg_url = url::Url::parse(configured).ok()?;
    let cand_url = url::Url::parse(candidate).ok()?;
    if !matches!(cfg_url.scheme(), "http" | "https")
        || !cfg_url.username().is_empty()
        || cfg_url.password().is_some()
        || !cand_url.username().is_empty()
        || cand_url.password().is_some()
    {
        return None;
    }
    let cfg_host = cfg_url.host_str()?.to_ascii_lowercase();
    let cand_host = cand_url.host_str()?.to_ascii_lowercase();
    let same_origin = cfg_url.scheme().eq_ignore_ascii_case(cand_url.scheme())
        && cfg_host == cand_host
        && cfg_url.port_or_known_default() == cand_url.port_or_known_default();
    same_origin.then_some(candidate)
}

fn cache_hit_result(report: CachedTickerReport) -> Layer2TickerReportResult {
    Layer2TickerReportResult {
        report,
        from_cache: true,
        lease_id: None,
        role: None,
        room_turns_posted: 0,
        fact_checks_submitted: 0,
        published_by_self: false,
    }
}

fn initiator_fallback_expired(
    claim: &ClaimTickerReportResponse,
    fallback_started: Instant,
    config: &TickerCrowdsourceConfig,
) -> bool {
    if let Some(raw) = claim.deadline_at_utc.as_deref() {
        if let Ok(dt) = DateTime::parse_from_rfc3339(raw.trim()) {
            let clamped = claim
                .initiator_grace_secs
                .unwrap_or(0)
                .min(MAX_INITIATOR_GRACE_SECS) as i64;
            if let Some(expiry) = dt
                .with_timezone(&Utc)
                .checked_add_signed(chrono::Duration::seconds(clamped))
            {
                if Utc::now() >= expiry {
                    return true;
                }
            }
        }
    }
    fallback_started.elapsed() >= config.initiator_fallback_after
}

fn decode_contributed_report(raw: &str) -> Result<CachedTickerReport> {
    let val: Value = serde_json::from_str(raw).context("invalid contribute response JSON")?;
    if let Some(inner) = val.get("report") {
        serde_json::from_value(inner.clone()).context("invalid contribute.report JSON")
    } else {
        serde_json::from_value(val).context("invalid contributed report JSON")
    }
}

impl fmt::Debug for TickerCrowdsourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TickerCrowdsourceConfig")
            .field("api_base_url", &self.api_base_url)
            .field("api_key", &"[REDACTED]")
            .field("vanilla_crowdsource", &self.vanilla_crowdsource)
            .field("agent_id", &self.launch_spec.agent_id)
            .field("agent_room_url", &self.agent_room_url)
            .field(
                "agent_room_api_key",
                &self.agent_room_api_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("agent_room_id", &self.agent_room_id)
            .field("tlsn_prover_url", &self.tlsn_prover_url)
            .finish()
    }
}

fn first_non_empty<'a>(candidates: &[Option<&'a str>]) -> Option<&'a str> {
    candidates
        .iter()
        .copied()
        .flatten()
        .map(str::trim)
        .find(|s| !s.is_empty())
}

fn ct_eq_str(a: &str, b: &str) -> bool {
    let (ab, bb) = (a.as_bytes(), b.as_bytes());
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}

#[cfg(test)]
#[path = "crowdsource_report_tests.rs"]
mod tests;
