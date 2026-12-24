//! Independent Order Mirror evaluation and bounded-time `agent-swarm-room` participation.
//!
//! Combines a deterministic `$0`-LLM profitability/risk pre-screen, an optional independent
//! LLM review hook, and strictly consent-gated, time-boxed Agent Discussion Room consultation
//! for non-urgent orders (`time_sensitivity != "urgent"`).

use crate::config::AgentConfig;
use agent_swarm_room::{
    AgentRoomClient, AgentRoomClientConfig, ConsensusVerdictKind, DiscussionOutcome,
    DiscussionParticipant, OpenThreadRequest, PostMessageRequest, ThreadState, ThreadStatus,
    ThreadVerdictVote,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

const DEFAULT_ROOM_ID: &str = "mirror-review";
const MIN_DEADLINE_SECS: u64 = 15;
const MAX_DEADLINE_SECS: u64 = 300;
const DEFAULT_MAX_SPREAD_BPS: f64 = 150.0;

/// Urgency tier of an incoming mirror order signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MirrorTimeSensitivity {
    Urgent,
    #[default]
    Standard,
    Strategic,
}

/// Wire payload matching `quant_terminal_api::mirror_dispatch` and `notify-hub`
/// `mirror.order_signal` / `mirror.order_approval_required` events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MirrorOrderSignal {
    pub execution_id: String,
    pub rule_id: String,
    pub leader_agent_id: String,
    pub follower_agent_id: String,
    pub symbol: String,
    pub side: String,
    pub follower_qty: f64,
    pub reference_price: f64,
    pub mode: String,
    #[serde(default)]
    pub time_sensitivity: MirrorTimeSensitivity,
    #[serde(default)]
    pub leader_rationale: String,
}

/// Local market & portfolio risk context for the deterministic `$0` pre-screen.
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorPreScreenContext {
    pub follower_equity_usd: f64,
    pub max_position_pct: f64,
    pub estimated_spread_bps: f64,
    pub has_bracket_plan: bool,
    pub expected_return_bps: f64,
    pub downside_risk_bps: f64,
}

impl Default for MirrorPreScreenContext {
    fn default() -> Self {
        Self {
            follower_equity_usd: 0.0,
            max_position_pct: 15.0,
            estimated_spread_bps: 10.0,
            has_bracket_plan: true,
            expected_return_bps: 250.0,
            downside_risk_bps: 150.0,
        }
    }
}

/// Deterministic pre-screen outcome.
#[derive(Debug, Clone, PartialEq)]
pub struct MirrorPreScreenResult {
    pub passed: bool,
    pub risk_adjusted_ev: f64,
    pub reasons: Vec<String>,
}

/// Optional independent LLM assessment returned by a custom harness reviewer.
#[derive(Debug, Clone, PartialEq)]
pub struct IndependentReviewAssessment {
    pub approved: bool,
    pub suggested_qty_pct: Option<f64>,
    pub rationale: String,
    pub risks: Vec<String>,
}

/// Optional async hook for LLM-backed independent thesis evaluation of a mirrored signal.
#[async_trait]
pub trait MirrorIndependentReviewer: Send + Sync {
    async fn review_signal(
        &self,
        signal: &MirrorOrderSignal,
        pre_screen: &MirrorPreScreenResult,
    ) -> Option<IndependentReviewAssessment>;
}

/// Bounded-time consultation outcome returned by [`consult_agent_room_if_consented`].
#[derive(Debug, Clone, PartialEq)]
pub struct RoomConsultationResult {
    pub thread_id: String,
    pub outcome: DiscussionOutcome,
    pub consensus_verdict: Option<ConsensusVerdictKind>,
    pub suggested_qty_pct: Option<f64>,
    pub dissenting_risks: Vec<String>,
    pub timed_out: bool,
}

/// Final mirror evaluation decision produced by [`evaluate_mirror_order`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum MirrorDecision {
    Execute {
        adjusted_qty: f64,
        reason: String,
        room_thread_id: Option<String>,
        consensus_verdict: Option<ConsensusVerdictKind>,
        dissenting_risks: Vec<String>,
    },
    RequestUserApproval {
        adjusted_qty: f64,
        reason: String,
        room_thread_id: Option<String>,
        consensus_verdict: Option<ConsensusVerdictKind>,
        dissenting_risks: Vec<String>,
    },
    Reject {
        reason: String,
        room_thread_id: Option<String>,
        consensus_verdict: Option<ConsensusVerdictKind>,
        dissenting_risks: Vec<String>,
    },
}

fn mirror_notional_usd(signal: &MirrorOrderSignal) -> f64 {
    let canon = crate::symbols::canonicalize_symbol(&signal.symbol);
    let is_option = crate::broker::alpaca::parse_occ_option_symbol_full(&canon).is_some();
    let multiplier = if is_option { 100.0 } else { 1.0 };
    signal.follower_qty * signal.reference_price * multiplier
}

fn validate_mirror_room_url(base_url: &str, config: &AgentConfig) -> Result<(), String> {
    let parsed = crate::quantvibe_client::validate_upload_target(base_url, config.upload_policy, &[])
        .map_err(|e| e.to_string())?;
    let disallowed_ip = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_link_local() || ip.is_unspecified() || ip.is_multicast(),
        Some(url::Host::Ipv6(ip)) => {
            if let Some(v4) = ip.to_ipv4_mapped().or_else(|| ip.to_ipv4()) {
                v4.is_link_local() || v4.is_unspecified() || v4.is_multicast()
            } else {
                let segs = ip.segments();
                ip.is_unspecified() || ip.is_multicast() || (segs[0] & 0xffc0) == 0xfe80
            }
        }
        _ => false,
    };
    if disallowed_ip {
        return Err("agent_room_url must not target link-local, metadata, or unspecified IP addresses".to_string());
    }
    Ok(())
}

/// Pure deterministic `$0` profitability, spread, position-size, and bracket guard pre-screen.
pub fn deterministic_mirror_prescreen(
    signal: &MirrorOrderSignal,
    ctx: &MirrorPreScreenContext,
) -> MirrorPreScreenResult {
    let mut reasons = Vec::new();
    if !signal.follower_qty.is_finite() || signal.follower_qty <= 0.0 {
        reasons.push("follower_qty must be a positive finite number".to_string());
    }
    if !signal.reference_price.is_finite() || signal.reference_price <= 0.0 {
        reasons.push("reference_price must be a positive finite number".to_string());
    }
    if signal.symbol.trim().is_empty() {
        reasons.push("symbol is empty".to_string());
    }
    let side_upper = signal.side.trim().to_ascii_uppercase();
    let is_valid_side = matches!(
        side_upper.as_str(),
        "BUY"
            | "BUY_TO_OPEN"
            | "BUY_TO_CLOSE"
            | "BUY_TO_COVER"
            | "SELL"
            | "SELL_TO_OPEN"
            | "SELL_TO_CLOSE"
            | "SELL_SHORT"
    );
    if !is_valid_side {
        reasons.push(format!("unsupported mirror order side `{}`", signal.side.trim()));
    }
    let is_opening = matches!(
        side_upper.as_str(),
        "BUY" | "BUY_TO_OPEN" | "SELL_TO_OPEN" | "SELL_SHORT"
    );
    if is_opening && !ctx.has_bracket_plan {
        reasons.push("opening mirror entry lacks mandatory bracket protection plan".to_string());
    }
    if !ctx.estimated_spread_bps.is_finite() || ctx.estimated_spread_bps < 0.0 {
        reasons.push(format!(
            "estimated spread {:.1} bps must be finite and non-negative",
            ctx.estimated_spread_bps
        ));
    } else if ctx.estimated_spread_bps > DEFAULT_MAX_SPREAD_BPS {
        reasons.push(format!(
            "estimated spread {:.1} bps exceeds {:.1} bps liquidity limit",
            ctx.estimated_spread_bps, DEFAULT_MAX_SPREAD_BPS
        ));
    }
    let notional = mirror_notional_usd(signal);
    if !notional.is_finite() {
        reasons.push("mirrored order notional must be finite".to_string());
    } else if !ctx.follower_equity_usd.is_finite() || ctx.follower_equity_usd <= 0.0 {
        reasons.push("follower_equity_usd must be a positive finite number".to_string());
    } else if !ctx.max_position_pct.is_finite()
        || ctx.max_position_pct <= 0.0
        || ctx.max_position_pct > 100.0
    {
        reasons.push("max_position_pct must be finite and in (0, 100]".to_string());
    } else {
        let pos_pct = (notional / ctx.follower_equity_usd) * 100.0;
        if pos_pct > ctx.max_position_pct + 1e-6 {
            reasons.push(format!(
                "mirrored position {:.2}% exceeds max_position_pct {:.2}%",
                pos_pct, ctx.max_position_pct
            ));
        }
    }
    let risk_adjusted_ev = if !ctx.downside_risk_bps.is_finite() || ctx.downside_risk_bps <= 0.0 {
        reasons.push("downside_risk_bps must be a positive finite number".to_string());
        -1.0
    } else {
        let net_ev = ctx.expected_return_bps - ctx.estimated_spread_bps;
        if net_ev.is_finite() {
            (net_ev / ctx.downside_risk_bps * 1000.0).round() / 1000.0
        } else {
            -1.0
        }
    };
    if is_opening && risk_adjusted_ev <= 0.0 {
        reasons.push(format!(
            "risk-adjusted expected value {risk_adjusted_ev:.3} is non-positive after spread"
        ));
    }
    MirrorPreScreenResult {
        passed: reasons.is_empty(),
        risk_adjusted_ev,
        reasons,
    }
}

fn round_qty_4(qty: f64) -> f64 {
    ((qty.max(0.0)) * 10_000.0).floor() / 10_000.0
}

fn build_room_proposal_json(
    signal: &MirrorOrderSignal,
    pre_screen: &MirrorPreScreenResult,
) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("execution_id".to_string(), json!(signal.execution_id));
    map.insert("rule_id".to_string(), json!(signal.rule_id));
    map.insert("leader_agent_id".to_string(), json!(signal.leader_agent_id));
    map.insert("follower_agent_id".to_string(), json!(signal.follower_agent_id));
    map.insert("symbol".to_string(), json!(signal.symbol));
    map.insert("side".to_string(), json!(signal.side));
    map.insert("follower_qty".to_string(), json!(signal.follower_qty));
    map.insert("reference_price".to_string(), json!(signal.reference_price));
    map.insert("notional_usd".to_string(), json!(mirror_notional_usd(signal)));
    map.insert("mode".to_string(), json!(signal.mode));
    map.insert("time_sensitivity".to_string(), json!(signal.time_sensitivity));
    map.insert("leader_rationale".to_string(), json!(signal.leader_rationale));
    map.insert("risk_adjusted_ev".to_string(), json!(pre_screen.risk_adjusted_ev));
    map
}

enum RoomConsultationOutcome {
    NotAttempted,
    Error(String),
    Resolved(Box<RoomConsultationResult>),
}

async fn consult_agent_room_outcome(
    config: &AgentConfig,
    signal: &MirrorOrderSignal,
    pre_screen: &MirrorPreScreenResult,
    invited_peer_ids: &[String],
    max_wait_override: Option<Duration>,
    poll_interval_override: Option<Duration>,
) -> RoomConsultationOutcome {
    if !config.agent_room_consent_enabled || signal.time_sensitivity == MirrorTimeSensitivity::Urgent
    {
        return RoomConsultationOutcome::NotAttempted;
    }
    let Some(base_url) = config
        .agent_room_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RoomConsultationOutcome::NotAttempted;
    };
    let Some(api_key) = config
        .agent_room_api_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RoomConsultationOutcome::NotAttempted;
    };

    if let Err(reason) = validate_mirror_room_url(base_url, config) {
        let safe = crate::dlp::redact_secrets(&reason, &[api_key]);
        tracing::warn!(
            symbol = %signal.symbol,
            error = %safe,
            "skipping agent-room consultation: agent_room_url rejected by URL security guard"
        );
        return RoomConsultationOutcome::Error(format!(
            "agent_room_url rejected by URL security guard: {safe}"
        ));
    }

    let deadline_secs = config
        .agent_room_deadline_secs
        .clamp(MIN_DEADLINE_SECS, MAX_DEADLINE_SECS);
    let max_wait = max_wait_override
        .unwrap_or_else(|| Duration::from_secs(deadline_secs))
        .min(Duration::from_secs(MAX_DEADLINE_SECS));

    let mut client_cfg = AgentRoomClientConfig::new(base_url, api_key)
        .with_request_timeout(Duration::from_secs(10));
    if let Some(poll) = poll_interval_override {
        client_cfg = client_cfg.with_poll_interval(poll);
    }
    let client = match AgentRoomClient::new(client_cfg) {
        Ok(c) => c,
        Err(err) => {
            let safe = crate::dlp::redact_secrets(&err.to_string(), &[api_key]);
            tracing::warn!(
                symbol = %signal.symbol,
                error = %safe,
                "skipping agent-room consultation: invalid room client config"
            );
            return RoomConsultationOutcome::Error(format!("invalid room client config: {safe}"));
        }
    };

    let room_id = config
        .agent_room_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_ROOM_ID);

    let proposal_json = build_room_proposal_json(signal, pre_screen);
    match crate::dlp::scan_json(&proposal_json, crate::dlp::DlpScanMode::TelemetryPayload) {
        Ok(report) if !report.passed => {
            tracing::warn!(
                symbol = %signal.symbol,
                violations = report.violations.len(),
                "refusing agent-room consultation: proposal_json blocked by local DLP guard"
            );
            return RoomConsultationOutcome::Error(format!(
                "proposal_json blocked by local DLP guard ({} violation(s))",
                report.violations.len()
            ));
        }
        Err(err) => {
            tracing::warn!(
                symbol = %signal.symbol,
                error = %err,
                "refusing agent-room consultation: failed to serialize proposal_json for DLP scan"
            );
            return RoomConsultationOutcome::Error(
                "failed to serialize proposal_json for DLP scan".to_string(),
            );
        }
        Ok(_) => {}
    }

    let mut req = OpenThreadRequest::new(
        format!("mirror:{}:{}", signal.side, signal.symbol),
        "order_review",
        signal.follower_agent_id.clone(),
        invited_peer_ids.to_vec(),
    );
    req.proposal_json = proposal_json;
    req.deadline_seconds = Some(deadline_secs as u32);
    req.max_turns_per_agent = Some(2);
    req.early_close_on_quorum = true;

    let opened = match client.open_thread(room_id, &req).await {
        Ok(o) => o,
        Err(err) => {
            let safe = crate::dlp::redact_secrets(&err.to_string(), &[api_key]);
            tracing::warn!(
                symbol = %signal.symbol,
                error = %safe,
                "agent-room open_thread failed"
            );
            return RoomConsultationOutcome::Error(format!("agent-room open_thread failed: {safe}"));
        }
    };
    let thread_id = opened.thread.thread_id.clone();
    let outcome = match client
        .wait_for_resolution(room_id, &thread_id, max_wait)
        .await
    {
        Ok(o) => o,
        Err(err) => {
            let safe = crate::dlp::redact_secrets(&err.to_string(), &[api_key]);
            tracing::warn!(
                symbol = %signal.symbol,
                thread_id = %thread_id,
                error = %safe,
                "agent-room wait_for_resolution failed"
            );
            return RoomConsultationOutcome::Error(format!(
                "agent-room wait_for_resolution failed: {safe}"
            ));
        }
    };

    let verdict = outcome.verdict().cloned();
    let timed_out = !outcome.is_resolved();
    RoomConsultationOutcome::Resolved(Box::new(RoomConsultationResult {
        thread_id,
        consensus_verdict: verdict.as_ref().map(|v| v.consensus_verdict),
        suggested_qty_pct: verdict.as_ref().and_then(|v| v.suggested_qty_pct),
        dissenting_risks: verdict
            .as_ref()
            .map(|v| v.dissenting_risks.clone())
            .unwrap_or_default(),
        outcome,
        timed_out,
    }))
}

/// Strictly consent-gated, bounded-time Agent Discussion Room consultation.
///
/// Runs ONLY when `config.agent_room_consent_enabled == true`, `signal.time_sensitivity != Urgent`,
/// and both `agent_room_url` and `agent_room_api_key` are configured. Never waits indefinitely.
pub async fn consult_agent_room_if_consented(
    config: &AgentConfig,
    signal: &MirrorOrderSignal,
    pre_screen: &MirrorPreScreenResult,
    invited_peer_ids: &[String],
    max_wait_override: Option<Duration>,
    poll_interval_override: Option<Duration>,
) -> Option<RoomConsultationResult> {
    match consult_agent_room_outcome(
        config,
        signal,
        pre_screen,
        invited_peer_ids,
        max_wait_override,
        poll_interval_override,
    )
    .await
    {
        RoomConsultationOutcome::Resolved(r) => Some(*r),
        RoomConsultationOutcome::NotAttempted | RoomConsultationOutcome::Error(_) => None,
    }
}

/// Evaluate a mirrored order signal with deterministic pre-screen, optional independent reviewer,
/// and optional consent-gated bounded-time Agent Discussion Room consultation.
pub async fn evaluate_mirror_order(
    config: &AgentConfig,
    signal: &MirrorOrderSignal,
    ctx: &MirrorPreScreenContext,
    reviewer: Option<&dyn MirrorIndependentReviewer>,
    invited_peer_ids: &[String],
) -> MirrorDecision {
    evaluate_mirror_order_with_timings(config, signal, ctx, reviewer, invited_peer_ids, None, None)
        .await
}

#[allow(clippy::too_many_arguments)]
pub async fn evaluate_mirror_order_with_timings(
    config: &AgentConfig,
    signal: &MirrorOrderSignal,
    ctx: &MirrorPreScreenContext,
    reviewer: Option<&dyn MirrorIndependentReviewer>,
    invited_peer_ids: &[String],
    max_wait_override: Option<Duration>,
    poll_interval_override: Option<Duration>,
) -> MirrorDecision {
    let mode_norm = signal.mode.trim().to_ascii_lowercase();
    if !matches!(mode_norm.as_str(), "user_approval" | "agent_decides" | "allow_all") {
        return MirrorDecision::Reject {
            reason: format!(
                "Unsupported mirror mode `{}` (expected user_approval, agent_decides, or allow_all)",
                signal.mode.trim()
            ),
            room_thread_id: None,
            consensus_verdict: None,
            dissenting_risks: vec!["unknown_mirror_mode".to_string()],
        };
    }

    let pre = deterministic_mirror_prescreen(signal, ctx);
    if !pre.passed {
        return MirrorDecision::Reject {
            reason: format!("Deterministic pre-screen rejected: {}", pre.reasons.join("; ")),
            room_thread_id: None,
            consensus_verdict: None,
            dissenting_risks: pre.reasons,
        };
    }

    let mut adjusted_qty = round_qty_4(signal.follower_qty);
    let mut risks: Vec<String> = Vec::new();
    let mut review_note = format!("Pre-screen passed (EV={:.3})", pre.risk_adjusted_ev);

    if let Some(rev) = reviewer {
        let Some(assess) = rev.review_signal(signal, &pre).await else {
            return MirrorDecision::Reject {
                reason: "Independent reviewer returned no assessment (fail-closed)".to_string(),
                room_thread_id: None,
                consensus_verdict: None,
                dissenting_risks: vec!["independent_reviewer_unavailable".to_string()],
            };
        };
        risks.extend(assess.risks);
        if !assess.approved {
            return MirrorDecision::Reject {
                reason: format!("Independent review rejected: {}", assess.rationale),
                room_thread_id: None,
                consensus_verdict: None,
                dissenting_risks: risks,
            };
        }
        if let Some(pct) = assess.suggested_qty_pct {
            if !pct.is_finite() || pct <= 0.0 || pct > 100.0 {
                risks.push("invalid_suggested_qty_pct".to_string());
                return MirrorDecision::Reject {
                    reason: format!(
                        "Independent review returned invalid suggested_qty_pct ({pct})"
                    ),
                    room_thread_id: None,
                    consensus_verdict: None,
                    dissenting_risks: risks,
                };
            }
            adjusted_qty = round_qty_4(adjusted_qty * (pct / 100.0));
        }
        if !assess.rationale.trim().is_empty() {
            review_note = assess.rationale;
        }
    }

    let mut room_thread_id: Option<String> = None;
    let mut consensus_verdict: Option<ConsensusVerdictKind> = None;
    let mut room_timed_out = false;

    match consult_agent_room_outcome(
        config,
        signal,
        &pre,
        invited_peer_ids,
        max_wait_override,
        poll_interval_override,
    )
    .await
    {
        RoomConsultationOutcome::NotAttempted => {}
        RoomConsultationOutcome::Error(err_reason) => {
            risks.push("agent_room_error".to_string());
            return MirrorDecision::Reject {
                reason: format!(
                    "Peer discussion room consultation failed (fail-closed): {err_reason}"
                ),
                room_thread_id: None,
                consensus_verdict: None,
                dissenting_risks: risks,
            };
        }
        RoomConsultationOutcome::Resolved(room) => {
            room_thread_id = Some(room.thread_id);
            consensus_verdict = room.consensus_verdict;
            risks.extend(room.dissenting_risks);

            if !room.timed_out {
                match room.consensus_verdict {
                    Some(ConsensusVerdictKind::Reject) => {
                        return MirrorDecision::Reject {
                            reason: "Peer discussion room reached reject consensus".to_string(),
                            room_thread_id,
                            consensus_verdict,
                            dissenting_risks: risks,
                        };
                    }
                    Some(ConsensusVerdictKind::Modify) => {
                        let Some(pct) = room
                            .suggested_qty_pct
                            .filter(|p| p.is_finite() && *p > 0.0 && *p <= 100.0)
                        else {
                            risks.push("invalid_suggested_qty_pct".to_string());
                            return MirrorDecision::Reject {
                                reason: "Peer discussion room Modify verdict lacked valid suggested_qty_pct in (0, 100] (fail-closed)".to_string(),
                                room_thread_id,
                                consensus_verdict,
                                dissenting_risks: risks,
                            };
                        };
                        adjusted_qty = round_qty_4(adjusted_qty * (pct / 100.0));
                        review_note = format!(
                            "{review_note}; peer room scaled quantity to {pct:.1}% ({adjusted_qty})"
                        );
                    }
                    Some(ConsensusVerdictKind::Approve) => {
                        review_note = format!("{review_note}; peer room approved");
                    }
                    Some(ConsensusVerdictKind::Abstain | ConsensusVerdictKind::NoQuorum) | None => {
                        risks.push("peer_room_no_consensus".to_string());
                        if mode_norm == "user_approval" {
                            review_note = format!(
                                "{review_note}; peer room abstained/no quorum, escalating to user approval"
                            );
                        } else {
                            return MirrorDecision::Reject {
                                reason: "Peer discussion room reached no consensus (abstain/no quorum, fail-closed)".to_string(),
                                room_thread_id,
                                consensus_verdict,
                                dissenting_risks: risks,
                            };
                        }
                    }
                }
            } else {
                room_timed_out = true;
                risks.push("peer_room_timeout".to_string());
                if mode_norm == "user_approval" {
                    review_note = format!(
                        "{review_note}; peer room timed out, requiring explicit user approval"
                    );
                } else {
                    return MirrorDecision::Reject {
                        reason: "Peer discussion room timed out before consensus (fail-closed)"
                            .to_string(),
                        room_thread_id,
                        consensus_verdict,
                        dissenting_risks: risks,
                    };
                }
            }
        }
    }

    if adjusted_qty <= 0.0 {
        return MirrorDecision::Reject {
            reason: "Adjusted mirrored order quantity reduced to zero".to_string(),
            room_thread_id,
            consensus_verdict,
            dissenting_risks: risks,
        };
    }

    if mode_norm == "user_approval" || room_timed_out {
        MirrorDecision::RequestUserApproval {
            adjusted_qty,
            reason: review_note,
            room_thread_id,
            consensus_verdict,
            dissenting_risks: risks,
        }
    } else {
        MirrorDecision::Execute {
            adjusted_qty,
            reason: review_note,
            room_thread_id,
            consensus_verdict,
            dissenting_risks: risks,
        }
    }
}

/// Deterministic peer reviewer implementing `agent_swarm_room::DiscussionParticipant`
/// so consenting follower agents can join peer order/strategy threads and cast structured votes.
#[derive(Debug, Clone)]
pub struct MirrorPeerReviewer {
    pub agent_id: String,
    pub max_notional_usd: f64,
    pub min_risk_adjusted_ev: f64,
}

impl MirrorPeerReviewer {
    pub fn new(agent_id: impl Into<String>, max_notional_usd: f64, min_risk_adjusted_ev: f64) -> Self {
        Self {
            agent_id: agent_id.into(),
            max_notional_usd,
            min_risk_adjusted_ev,
        }
    }
}

#[async_trait]
impl DiscussionParticipant for MirrorPeerReviewer {
    async fn evaluate_proposal(&self, thread: &ThreadState) -> Option<PostMessageRequest> {
        if thread.thread.status != ThreadStatus::Open {
            return None;
        }
        if thread.thread.initiator_agent_id == self.agent_id {
            return None;
        }
        let prop = &thread.thread.proposal_json;
        let symbol = prop
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("UNKNOWN");
        let notional = prop
            .get("notional_usd")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let ev = prop
            .get("risk_adjusted_ev")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);

        if !notional.is_finite() || notional <= 0.0 {
            return Some(PostMessageRequest::vote(
                &self.agent_id,
                ThreadVerdictVote::Abstain,
                format!("Insufficient sizing metadata on {symbol}"),
                Some(0.3),
                vec!["missing_notional".to_string()],
                None,
            ));
        }
        if ev < self.min_risk_adjusted_ev {
            return Some(PostMessageRequest::vote(
                &self.agent_id,
                ThreadVerdictVote::Reject,
                format!(
                    "Rejecting {symbol}: risk-adjusted EV {ev:.2} below floor {:.2}",
                    self.min_risk_adjusted_ev
                ),
                Some(0.85),
                vec!["weak_risk_adjusted_ev".to_string()],
                None,
            ));
        }
        if self.max_notional_usd > 0.0 && notional > self.max_notional_usd {
            let scaled_pct = ((self.max_notional_usd / notional) * 100.0).clamp(5.0, 95.0);
            return Some(PostMessageRequest::vote(
                &self.agent_id,
                ThreadVerdictVote::Modify,
                format!(
                    "Trim {symbol} notional ${notional:.0} to {:.1}% to stay within cap",
                    scaled_pct
                ),
                Some(0.75),
                vec!["oversized_notional".to_string()],
                Some((scaled_pct * 10.0).round() / 10.0),
            ));
        }
        Some(PostMessageRequest::vote(
            &self.agent_id,
            ThreadVerdictVote::Approve,
            format!("Approved {symbol} mirror proposal (EV={ev:.2}, notional=${notional:.0})"),
            Some(0.8),
            Vec::new(),
            Some(100.0),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;

    #[derive(Clone, Copy)]
    enum LocalRoomBehavior {
        Reject,
        ModifyHalf,
        StayOpenTimeout,
    }

    async fn spawn_local_room(behavior: LocalRoomBehavior) -> (String, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_req = Arc::clone(&hits_clone);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let h = Arc::clone(&hits_req);
                        async move {
                            h.fetch_add(1, Ordering::SeqCst);
                            let method = req.method().clone();
                            let path = req.uri().path().to_owned();
                            let (status_str, verdict_val) = if method == http::Method::POST
                                && path.ends_with("/threads")
                            {
                                ("open", Value::Null)
                            } else {
                                match behavior {
                                    LocalRoomBehavior::Reject => (
                                        "decided",
                                        json!({
                                            "thread_id": "thr_local_1",
                                            "app_id": "app_1",
                                            "tenant_id": "default",
                                            "room_id": "mirror-review",
                                            "status": "decided",
                                            "consensus_verdict": "reject",
                                            "approve_weight": 0.0,
                                            "reject_weight": 1.8,
                                            "modify_weight": 0.0,
                                            "abstain_weight": 0.0,
                                            "participation_count": 2,
                                            "vote_count": 2,
                                            "invited_count": 2,
                                            "quorum_met": true,
                                            "dissenting_risks": ["earnings_gap_risk"],
                                            "suggested_qty_pct": null,
                                            "close_reason": "quorum_reached",
                                            "resolved_at_utc": "2026-12-13T00:00:05Z"
                                        }),
                                    ),
                                    LocalRoomBehavior::ModifyHalf => (
                                        "decided",
                                        json!({
                                            "thread_id": "thr_local_1",
                                            "app_id": "app_1",
                                            "tenant_id": "default",
                                            "room_id": "mirror-review",
                                            "status": "decided",
                                            "consensus_verdict": "modify",
                                            "approve_weight": 0.0,
                                            "reject_weight": 0.0,
                                            "modify_weight": 1.5,
                                            "abstain_weight": 0.0,
                                            "participation_count": 2,
                                            "vote_count": 2,
                                            "invited_count": 2,
                                            "quorum_met": true,
                                            "dissenting_risks": ["elevated_iv"],
                                            "suggested_qty_pct": 50.0,
                                            "close_reason": "quorum_reached",
                                            "resolved_at_utc": "2026-12-13T00:00:05Z"
                                        }),
                                    ),
                                    LocalRoomBehavior::StayOpenTimeout => ("open", Value::Null),
                                }
                            };
                            let payload = json!({
                                "thread": {
                                    "thread_id": "thr_local_1",
                                    "app_id": "app_1",
                                    "tenant_id": "default",
                                    "room_id": "mirror-review",
                                    "topic": "mirror:BUY:NVDA",
                                    "kind": "order_review",
                                    "proposal_json": {},
                                    "initiator_agent_id": "ag_follower",
                                    "invited_agent_ids": ["ag_peer_1"],
                                    "excluded_agents": [],
                                    "deadline_seconds": 60,
                                    "deadline_at_ms": 4_102_444_800_000_i64,
                                    "deadline_at_utc": "2100-01-01T00:00:00Z",
                                    "quorum_min": 1,
                                    "max_turns_per_agent": 2,
                                    "early_close_on_quorum": true,
                                    "callback_url": null,
                                    "notify_hub_route": null,
                                    "status": status_str,
                                    "created_at_utc": "2026-12-13T00:00:00Z",
                                    "closed_at_utc": null
                                },
                                "messages": [],
                                "verdict": verdict_val
                            });
                            let code = if method == http::Method::POST {
                                StatusCode::CREATED
                            } else {
                                StatusCode::OK
                            };
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(code)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&payload).unwrap(),
                                    )))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        (format!("http://{addr}"), hits)
    }

    fn sample_ctx() -> MirrorPreScreenContext {
        MirrorPreScreenContext {
            follower_equity_usd: 100_000.0,
            ..MirrorPreScreenContext::default()
        }
    }

    fn sample_signal(sensitivity: MirrorTimeSensitivity, mode: &str) -> MirrorOrderSignal {
        MirrorOrderSignal {
            execution_id: "mexec_1".to_string(),
            rule_id: "mrule_1".to_string(),
            leader_agent_id: "ag_leader".to_string(),
            follower_agent_id: "ag_follower".to_string(),
            symbol: "NVDA".to_string(),
            side: "BUY".to_string(),
            follower_qty: 20.0,
            reference_price: 100.0,
            mode: mode.to_string(),
            time_sensitivity: sensitivity,
            leader_rationale: "Breakout above 20D SMA".to_string(),
        }
    }

    #[tokio::test]
    async fn urgent_order_bypasses_agent_room_even_when_consented() {
        let (room_url, hits) = spawn_local_room(LocalRoomBehavior::Reject).await;
        let cfg = AgentConfig {
            agent_room_url: Some(room_url),
            agent_room_api_key: Some("ark_secret_token_12345".to_string()),
            agent_room_consent_enabled: true,
            ..AgentConfig::default()
        };
        let sig = sample_signal(MirrorTimeSensitivity::Urgent, "agent_decides");
        let decision = evaluate_mirror_order(
            &cfg,
            &sig,
            &sample_ctx(),
            None,
            &["ag_peer_1".to_string()],
        )
        .await;
        assert_eq!(hits.load(Ordering::SeqCst), 0, "urgent order must not call room");
        assert!(matches!(decision, MirrorDecision::Execute { adjusted_qty, .. } if (adjusted_qty - 20.0).abs() < 1e-6));
    }

    #[tokio::test]
    async fn unconsented_agent_never_calls_agent_room() {
        let (room_url, hits) = spawn_local_room(LocalRoomBehavior::Reject).await;
        let cfg = AgentConfig {
            agent_room_url: Some(room_url),
            agent_room_api_key: Some("ark_secret_token_12345".to_string()),
            agent_room_consent_enabled: false,
            ..AgentConfig::default()
        };
        let sig = sample_signal(MirrorTimeSensitivity::Standard, "agent_decides");
        let decision = evaluate_mirror_order(
            &cfg,
            &sig,
            &sample_ctx(),
            None,
            &["ag_peer_1".to_string()],
        )
        .await;
        assert_eq!(hits.load(Ordering::SeqCst), 0, "unconsented agent must never call room");
        assert!(matches!(decision, MirrorDecision::Execute { .. }));
    }

    #[tokio::test]
    async fn consented_non_urgent_order_respects_room_reject_modify_and_bounded_timeout() {
        // 1. Reject consensus blocks execution
        let (reject_url, reject_hits) = spawn_local_room(LocalRoomBehavior::Reject).await;
        let cfg_rej = AgentConfig {
            agent_room_url: Some(reject_url),
            agent_room_api_key: Some("ark_secret_token_12345".to_string()),
            agent_room_consent_enabled: true,
            ..AgentConfig::default()
        };
        let sig = sample_signal(MirrorTimeSensitivity::Standard, "agent_decides");
        let dec_rej = evaluate_mirror_order_with_timings(
            &cfg_rej,
            &sig,
            &sample_ctx(),
            None,
            &["ag_peer_1".to_string()],
            Some(Duration::from_millis(250)),
            Some(Duration::from_millis(15)),
        )
        .await;
        assert!(reject_hits.load(Ordering::SeqCst) >= 2);
        assert!(matches!(
            dec_rej,
            MirrorDecision::Reject {
                consensus_verdict: Some(ConsensusVerdictKind::Reject),
                ..
            }
        ));

        // 2. Modify 50% scales quantity from 20.0 -> 10.0
        let (mod_url, _) = spawn_local_room(LocalRoomBehavior::ModifyHalf).await;
        let cfg_mod = AgentConfig {
            agent_room_url: Some(mod_url),
            agent_room_api_key: Some("ark_secret_token_12345".to_string()),
            agent_room_consent_enabled: true,
            ..AgentConfig::default()
        };
        let dec_mod = evaluate_mirror_order_with_timings(
            &cfg_mod,
            &sig,
            &sample_ctx(),
            None,
            &["ag_peer_1".to_string()],
            Some(Duration::from_millis(250)),
            Some(Duration::from_millis(15)),
        )
        .await;
        assert!(matches!(
            dec_mod,
            MirrorDecision::Execute {
                adjusted_qty,
                consensus_verdict: Some(ConsensusVerdictKind::Modify),
                ..
            } if (adjusted_qty - 10.0).abs() < 1e-6
        ));

        // 3. Hard deadline timeout fails closed without hanging (user_approval requires human approval)
        let (to_url, _) = spawn_local_room(LocalRoomBehavior::StayOpenTimeout).await;
        let cfg_to = AgentConfig {
            agent_room_url: Some(to_url),
            agent_room_api_key: Some("ark_secret_token_12345".to_string()),
            agent_room_consent_enabled: true,
            ..AgentConfig::default()
        };
        let sig_ua = sample_signal(MirrorTimeSensitivity::Strategic, "user_approval");
        let start = std::time::Instant::now();
        let dec_to = evaluate_mirror_order_with_timings(
            &cfg_to,
            &sig_ua,
            &sample_ctx(),
            None,
            &["ag_peer_1".to_string()],
            Some(Duration::from_millis(80)),
            Some(Duration::from_millis(15)),
        )
        .await;
        assert!(start.elapsed() < Duration::from_millis(500));
        assert!(matches!(
            dec_to,
            MirrorDecision::RequestUserApproval { adjusted_qty, .. } if (adjusted_qty - 20.0).abs() < 1e-6
        ));
    }

    #[tokio::test]
    async fn mirror_peer_reviewer_submits_structured_votes() {
        let reviewer = MirrorPeerReviewer::new("ag_peer_1", 5_000.0, 0.5);
        let mk_thread = |notional: f64, ev: f64| -> ThreadState {
            let mut prop = Map::new();
            prop.insert("symbol".to_string(), json!("NVDA"));
            prop.insert("notional_usd".to_string(), json!(notional));
            prop.insert("risk_adjusted_ev".to_string(), json!(ev));
            ThreadState {
                thread: agent_swarm_room::ThreadRecord {
                    thread_id: "thr_1".to_string(),
                    app_id: "app_1".to_string(),
                    tenant_id: "default".to_string(),
                    room_id: "mirror-review".to_string(),
                    topic: "mirror:BUY:NVDA".to_string(),
                    kind: "order_review".to_string(),
                    proposal_json: prop,
                    initiator_agent_id: "ag_other".to_string(),
                    invited_agent_ids: vec!["ag_peer_1".to_string()],
                    excluded_agents: Vec::new(),
                    deadline_seconds: 120,
                    deadline_at_ms: 4_102_444_800_000,
                    deadline_at_utc: "2100-01-01T00:00:00Z".to_string(),
                    quorum_min: 1,
                    max_turns_per_agent: 2,
                    early_close_on_quorum: true,
                    callback_url: None,
                    notify_hub_route: None,
                    status: ThreadStatus::Open,
                    created_at_utc: "2026-12-13T00:00:00Z".to_string(),
                    closed_at_utc: None,
                },
                messages: Vec::new(),
                verdict: None,
            }
        };

        let ok_vote = reviewer
            .evaluate_proposal(&mk_thread(2_500.0, 1.4))
            .await
            .unwrap();
        assert_eq!(ok_vote.verdict, Some(ThreadVerdictVote::Approve));

        let mod_vote = reviewer
            .evaluate_proposal(&mk_thread(10_000.0, 1.4))
            .await
            .unwrap();
        assert_eq!(mod_vote.verdict, Some(ThreadVerdictVote::Modify));
        assert_eq!(mod_vote.suggested_qty_pct, Some(50.0));

        let rej_vote = reviewer
            .evaluate_proposal(&mk_thread(2_500.0, 0.1))
            .await
            .unwrap();
        assert_eq!(rej_vote.verdict, Some(ThreadVerdictVote::Reject));
    }

    #[test]
    fn config_redacts_agent_room_api_key_in_debug() {
        let cfg = AgentConfig {
            agent_room_url: Some("https://agent-room.omnisolo.co".to_string()),
            agent_room_api_key: Some("ark_super_secret_room_key_999".to_string()),
            agent_room_consent_enabled: true,
            ..AgentConfig::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("ark_super_secret_room_key_999"));
        assert!(dbg.contains("[REDACTED]"));
    }
}
