//! Deterministic cross-agent fact-checking, `agent-swarm-room` turn posting, and consensus merge.

use crate::crowdsource_report::backends::normalize_stance;
use crate::crowdsource_report::{
    ContributeTickerReportRequest, FactCheckItem, PeerSubmission, RoundDiscrepancy,
    TickerResearchOutput,
};
use crate::dexter::relative_error_pct;
use crate::dlp::{redact_secrets, scan_json, DlpScanMode};
use agent_swarm_room::{
    AgentRoomClient, AgentRoomClientConfig, PostMessageRequest, ThreadMessageRole,
    ThreadVerdictVote,
};
use anyhow::{bail, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use url::Url;

const FACT_CHECK_MAX_REL_ERROR_PCT: f64 = 1.0;
const FACT_CHECK_ABS_FLOOR: f64 = 0.01;
const REL_BOUNDARY_EPS: f64 = 1e-9;
const ABS_BOUNDARY_EPS: f64 = 1e-12;

/// Deterministically fact-checks peer discrepancies and cited metrics against the Ground-Truth Pack.
///
/// - Numeric checks within `<= 1.0%` relative error OR `<= 0.01` absolute rounding floor are `"verified"`.
/// - Numeric checks exceeding both bounds are `"refuted"` with `expected_value`.
/// - Missing metrics, uncorroborated source URLs, and stance-only conflicts are `"disputed"`.
/// - Self-checks (`target_agent_id == agent_id`) are strictly skipped.
pub fn fact_check_discrepancies(
    agent_id: &str,
    ground_truth_metrics: &BTreeMap<String, f64>,
    discrepancies: &[RoundDiscrepancy],
    peer_submissions: &[PeerSubmission],
) -> Vec<FactCheckItem> {
    let self_id = agent_id.trim();
    let mut results = Vec::new();
    let mut checked_metrics: BTreeSet<(String, String)> = BTreeSet::new();

    for disc in discrepancies {
        let target = disc.target_agent_id.trim();
        if target.is_empty() || target == self_id {
            continue;
        }
        let disc_id = (!disc.discrepancy_id.trim().is_empty()).then(|| disc.discrepancy_id.clone());
        if let (Some(key), Some(claimed)) = (
            disc.metric_key.as_deref().map(str::trim).filter(|s| !s.is_empty()),
            disc.claimed_value,
        ) {
            checked_metrics.insert((target.to_owned(), key.to_ascii_lowercase()));
            results.push(evaluate_numeric_claim(
                disc_id,
                self_id,
                target,
                key,
                claimed,
                ground_truth_metrics,
            ));
        } else if let Some(raw_url) = disc
            .source_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let (verdict, note) = evaluate_source_url(target, raw_url, peer_submissions);
            results.push(FactCheckItem {
                discrepancy_id: disc_id,
                checker_agent_id: self_id.to_owned(),
                target_agent_id: target.to_owned(),
                metric_key: None,
                claimed_value: None,
                expected_value: None,
                source_url: Some(raw_url.to_owned()),
                verdict,
                note,
            });
        } else {
            let detail = if !disc.description.trim().is_empty() {
                disc.description.trim().to_owned()
            } else if let Some(st) = disc.peer_stance.as_deref().filter(|s| !s.trim().is_empty()) {
                format!("stance-only conflict with peer stance `{}`", st.trim())
            } else {
                format!("unverified qualitative discrepancy ({})", disc.kind.trim())
            };
            results.push(FactCheckItem {
                discrepancy_id: disc_id,
                checker_agent_id: self_id.to_owned(),
                target_agent_id: target.to_owned(),
                metric_key: None,
                claimed_value: None,
                expected_value: None,
                source_url: None,
                verdict: "disputed".to_owned(),
                note: detail,
            });
        }
    }

    for peer in peer_submissions {
        let target = peer.agent_id.trim();
        if target.is_empty() || target == self_id {
            continue;
        }
        for (key, &claimed) in &peer.cited_metrics {
            let trimmed_key = key.trim();
            if trimmed_key.is_empty()
                || checked_metrics.contains(&(target.to_owned(), trimmed_key.to_ascii_lowercase()))
            {
                continue;
            }
            if lookup_ground_truth_metric(ground_truth_metrics, trimmed_key).is_some()
                || !claimed.is_finite()
            {
                results.push(evaluate_numeric_claim(
                    None,
                    self_id,
                    target,
                    trimmed_key,
                    claimed,
                    ground_truth_metrics,
                ));
            }
        }
    }

    results
}

fn evaluate_numeric_claim(
    discrepancy_id: Option<String>,
    checker: &str,
    target: &str,
    metric_key: &str,
    claimed: f64,
    ground_truth: &BTreeMap<String, f64>,
) -> FactCheckItem {
    let expected = lookup_ground_truth_metric(ground_truth, metric_key);
    let (verdict, note) = match expected {
        Some(exp) if claimed.is_finite() && exp.is_finite() => {
            let abs_diff = (claimed - exp).abs();
            let rel_err = relative_error_pct(claimed, exp);
            if rel_err <= FACT_CHECK_MAX_REL_ERROR_PCT + REL_BOUNDARY_EPS
                || abs_diff <= FACT_CHECK_ABS_FLOOR + ABS_BOUNDARY_EPS
            {
                (
                    "verified".to_owned(),
                    format!(
                        "{metric_key} matches ground truth ({claimed:.4} vs {exp:.4}; rel={rel_err:.3}%, abs={abs_diff:.4})"
                    ),
                )
            } else {
                (
                    "refuted".to_owned(),
                    format!(
                        "{metric_key} diverges from ground truth (claimed {claimed:.4}, expected {exp:.4}; rel={rel_err:.3}%, abs={abs_diff:.4})"
                    ),
                )
            }
        }
        _ if !claimed.is_finite() => (
            "refuted".to_owned(),
            format!("{metric_key} has non-finite claimed value"),
        ),
        _ => (
            "disputed".to_owned(),
            format!("{metric_key} is absent from Ground-Truth Pack and cannot be verified"),
        ),
    };
    FactCheckItem {
        discrepancy_id,
        checker_agent_id: checker.to_owned(),
        target_agent_id: target.to_owned(),
        metric_key: Some(metric_key.to_owned()),
        claimed_value: claimed.is_finite().then_some(claimed),
        expected_value: expected,
        source_url: None,
        verdict,
        note,
    }
}

fn evaluate_source_url(
    target: &str,
    raw_url: &str,
    peers: &[PeerSubmission],
) -> (String, String) {
    let Ok(parsed) = Url::parse(raw_url) else {
        return (
            "disputed".to_owned(),
            format!("source URL `{raw_url}` is malformed and uncorroborated"),
        );
    };
    if parsed.scheme() != "https" || parsed.host_str().is_none() {
        return (
            "disputed".to_owned(),
            format!("source URL `{raw_url}` must use https:// and is uncorroborated"),
        );
    }
    let normalized = parsed.as_str();
    let corroborators: BTreeSet<&str> = peers
        .iter()
        .filter(|p| p.agent_id.trim() != target)
        .filter(|p| {
            p.sources
                .iter()
                .filter_map(|s| Url::parse(s.url.trim()).ok())
                .any(|u| u.as_str() == normalized)
        })
        .map(|p| p.agent_id.trim())
        .collect();
    if corroborators.is_empty() {
        (
            "disputed".to_owned(),
            format!("source URL `{normalized}` is uncorroborated by any peer submission"),
        )
    } else {
        (
            "verified".to_owned(),
            format!(
                "source URL `{normalized}` corroborated by {} peer(s)",
                corroborators.len()
            ),
        )
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn post_room_discussion_turns(
    room_url: &str,
    room_api_key: &str,
    room_id: &str,
    thread_id: &str,
    agent_id: &str,
    symbol: &str,
    own: &TickerResearchOutput,
    checks: &[FactCheckItem],
) -> usize {
    if !own.confidence.is_finite() {
        tracing::warn!(
            symbol,
            "skipping agent-room turns due to non-finite own confidence"
        );
        return 0;
    }
    let own_confidence = own.confidence.clamp(0.0, 1.0);
    let cfg = AgentRoomClientConfig::new(room_url, room_api_key)
        .with_request_timeout(Duration::from_secs(10));
    let client = match AgentRoomClient::new(cfg) {
        Ok(c) => c,
        Err(err) => {
            tracing::warn!(
                error = %redact_secrets(&err.to_string(), &[room_api_key]),
                "skipping agent-room turns due to invalid room config"
            );
            return 0;
        }
    };

    let mut turns = vec![PostMessageRequest::comment(
        agent_id,
        ThreadMessageRole::Opinion,
        format!(
            "{symbol} independent view: stance={} (conf={own_confidence:.2}) — {}",
            own.stance, own.headline_en
        ),
        Vec::new(),
    )];

    let refuted: Vec<&FactCheckItem> = checks.iter().filter(|c| c.verdict == "refuted").collect();
    let verified_cnt = checks.iter().filter(|c| c.verdict == "verified").count();
    let disputed: Vec<&FactCheckItem> = checks.iter().filter(|c| c.verdict == "disputed").collect();

    if !refuted.is_empty() {
        let details = refuted
            .iter()
            .take(5)
            .map(|c| format!("{}: {}", c.target_agent_id, c.note))
            .collect::<Vec<_>>()
            .join("; ");
        let risks = refuted
            .iter()
            .filter_map(|c| c.metric_key.as_ref().map(|k| format!("refuted:{k}")))
            .collect();
        turns.push(PostMessageRequest::comment(
            agent_id,
            ThreadMessageRole::Challenge,
            format!("Refuted {} peer metric claim(s): {details}", refuted.len()),
            risks,
        ));
    }

    if verified_cnt > 0 || !disputed.is_empty() {
        let dispute_summary = if disputed.is_empty() {
            String::new()
        } else {
            let joined = disputed
                .iter()
                .take(4)
                .map(|c| format!("{}: {}", c.target_agent_id, c.note))
                .collect::<Vec<_>>()
                .join("; ");
            format!("; disputed {}: {joined}", disputed.len())
        };
        let risks = disputed
            .iter()
            .map(|c| format!("disputed:{}", c.target_agent_id))
            .collect();
        turns.push(PostMessageRequest::comment(
            agent_id,
            ThreadMessageRole::Evidence,
            format!("Ground-Truth Pack check: {verified_cnt} verified{dispute_summary}"),
            risks,
        ));
    }

    let (vote_kind, vote_summary, vote_risks) = if !refuted.is_empty() {
        (
            ThreadVerdictVote::Modify,
            format!(
                "Modify {symbol} consensus to drop {} refuted claim(s) and keep Ground-Truth metrics",
                refuted.len()
            ),
            vec!["refuted_peer_metrics".to_owned()],
        )
    } else {
        let risks = if disputed.is_empty() {
            Vec::new()
        } else {
            vec!["unresolved_disputed_items".to_owned()]
        };
        (
            ThreadVerdictVote::Approve,
            format!(
                "Approve {symbol} consensus with stance={} ({verified_cnt} verified, {} disputed)",
                own.stance,
                disputed.len()
            ),
            risks,
        )
    };
    turns.push(PostMessageRequest::vote(
        agent_id,
        vote_kind,
        vote_summary,
        Some(own_confidence),
        vote_risks,
        None,
    ));

    let mut posted = 0usize;
    for turn in &turns {
        match scan_json(turn, DlpScanMode::TelemetryPayload) {
            Ok(report) if !report.passed => {
                tracing::warn!(
                    room_id,
                    thread_id,
                    role = ?turn.role,
                    violations = report.violations.len(),
                    "local DLP guard blocked outbound agent-room discussion turn"
                );
                continue;
            }
            Err(err) => {
                tracing::warn!(
                    room_id,
                    thread_id,
                    role = ?turn.role,
                    error = %err,
                    "failed serializing agent-room turn for DLP scan; skipping"
                );
                continue;
            }
            Ok(_) => {}
        }
        match client.post_message(room_id, thread_id, turn).await {
            Ok(_) => posted += 1,
            Err(err) => {
                tracing::warn!(
                    room_id,
                    thread_id,
                    role = ?turn.role,
                    error = %redact_secrets(&err.to_string(), &[room_api_key]),
                    "agent-room post_message failed; continuing fact-check flow"
                );
                break;
            }
        }
    }
    posted
}

#[allow(clippy::too_many_arguments)]
pub(super) fn merge_consensus_report(
    lease_id: &str,
    agent_id: &str,
    symbol: &str,
    cadence: &str,
    report_date: &str,
    ground_truth: &BTreeMap<String, f64>,
    own: &TickerResearchOutput,
    peers: &[PeerSubmission],
    checks: &[FactCheckItem],
) -> Result<ContributeTickerReportRequest> {
    if !own.confidence.is_finite() {
        bail!("own submission confidence must be finite");
    }
    let mut all: Vec<PeerSubmission> = Vec::with_capacity(peers.len() + 1);
    all.push(PeerSubmission {
        agent_id: agent_id.to_owned(),
        stance: normalize_stance(&own.stance),
        confidence: own.confidence.clamp(0.0, 1.0),
        headline_en: own.headline_en.clone(),
        headline_zh: own.headline_zh.clone(),
        report_markdown_en: own.report_markdown_en.clone(),
        report_markdown_zh: own.report_markdown_zh.clone(),
        cited_metrics: own.cited_metrics.clone(),
        sources: own.sources.clone(),
        key_claims: own.key_claims.clone(),
    });
    for p in peers {
        if p.agent_id.trim() != agent_id.trim() {
            let mut copy = p.clone();
            copy.stance = normalize_stance(&copy.stance);
            copy.confidence = if copy.confidence.is_finite() {
                copy.confidence.clamp(0.0, 1.0)
            } else {
                0.5
            };
            all.push(copy);
        }
    }

    let mut weights: BTreeMap<String, f64> = BTreeMap::new();
    for sub in &all {
        *weights.entry(sub.stance.clone()).or_insert(0.0) += sub.confidence.max(0.05);
    }
    let winning_stance = weights
        .into_iter()
        .max_by(|(sa, wa), (sb, wb)| wa.total_cmp(wb).then_with(|| sb.cmp(sa)))
        .map(|(s, _)| s)
        .unwrap_or_else(|| "neutral".to_owned());

    let aligned: Vec<&PeerSubmission> = all.iter().filter(|s| s.stance == winning_stance).collect();
    let confidence = if aligned.is_empty() {
        0.5
    } else {
        let mean = aligned.iter().map(|s| s.confidence).sum::<f64>() / aligned.len() as f64;
        (mean * 10_000.0).round() / 10_000.0
    };

    let lead = aligned
        .iter()
        .find(|s| s.agent_id == agent_id)
        .copied()
        .or_else(|| {
            aligned
                .iter()
                .copied()
                .max_by(|a, b| a.confidence.total_cmp(&b.confidence))
        })
        .unwrap_or(&all[0]);

    let mut cited_metrics = BTreeMap::new();
    let mut non_gt_claims: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for sub in &all {
        for (k, &v) in &sub.cited_metrics {
            if !v.is_finite() {
                continue;
            }
            if let Some(exp) = lookup_ground_truth_metric(ground_truth, k) {
                cited_metrics.insert(k.clone(), exp);
            } else {
                non_gt_claims.entry(k.clone()).or_default().push(v);
            }
        }
    }
    for (k, mut vals) in non_gt_claims {
        if vals.len() >= 2 {
            vals.sort_by(f64::total_cmp);
            let lo = vals[0];
            let hi = vals[vals.len() - 1];
            if relative_error_pct(lo, hi) <= FACT_CHECK_MAX_REL_ERROR_PCT + REL_BOUNDARY_EPS
                || (hi - lo).abs() <= FACT_CHECK_ABS_FLOOR + ABS_BOUNDARY_EPS
            {
                cited_metrics.insert(k, vals[vals.len() / 2]);
            }
        }
    }

    let mut seen_urls = BTreeSet::new();
    let mut sources = Vec::new();
    for sub in &all {
        for src in &sub.sources {
            if let Ok(u) = Url::parse(src.url.trim()) {
                if u.scheme() == "https" && seen_urls.insert(u.as_str().to_owned()) {
                    sources.push(src.clone());
                }
            }
        }
    }

    let mut dissenting_set = BTreeSet::new();
    for sub in &all {
        if sub.stance != winning_stance {
            dissenting_set.insert(format!(
                "{} dissented with stance `{}` (conf {:.2}): {}",
                sub.agent_id, sub.stance, sub.confidence, sub.headline_en
            ));
        }
    }
    for chk in checks {
        if chk.verdict == "refuted" || chk.verdict == "disputed" {
            dissenting_set.insert(format!(
                "[{}] {} -> {}: {}",
                chk.verdict, chk.checker_agent_id, chk.target_agent_id, chk.note
            ));
        }
    }
    let dissenting_notes: Vec<String> = dissenting_set.into_iter().collect();

    let mut md_en = lead.report_markdown_en.clone();
    let mut md_zh = lead.report_markdown_zh.clone();
    if !dissenting_notes.is_empty() {
        let bullets = dissenting_notes
            .iter()
            .map(|n| format!("- {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        md_en.push_str(&format!("\n\n## Peer Consensus & Dissenting Notes\n{bullets}\n"));
        md_zh.push_str(&format!("\n\n## 同行共识与异议记录\n{bullets}\n"));
    }

    let contributor_agent_ids: Vec<String> = all
        .iter()
        .map(|s| s.agent_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    Ok(ContributeTickerReportRequest {
        lease_id: lease_id.to_owned(),
        agent_id: agent_id.to_owned(),
        symbol: symbol.to_owned(),
        cadence: cadence.to_owned(),
        report_date: report_date.to_owned(),
        stance: winning_stance,
        confidence,
        headline_en: lead.headline_en.clone(),
        headline_zh: lead.headline_zh.clone(),
        report_markdown_en: md_en,
        report_markdown_zh: md_zh,
        cited_metrics,
        sources,
        dissenting_notes,
        contributor_agent_ids,
    })
}

fn lookup_ground_truth_metric(gt: &BTreeMap<String, f64>, raw_key: &str) -> Option<f64> {
    if let Some(&v) = gt.get(raw_key) {
        return Some(v);
    }
    gt.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(raw_key))
        .map(|(_, &v)| v)
}
