//! Strictly offline deterministic replay and audit of recorded Controlled Historical MCP
//! transcripts against immutable `inputs.sha256`-verified dataset packs.

use crate::controlled_mcp::{ControlledMcpServer, McpToolTraceEntry};
use crate::dataset::DatasetPack;
use crate::execution::{
    build_benchmark_input, evaluate_and_execute_session, ArmTrialTranscript,
    SessionExecutionRecord, TRANSCRIPT_SCHEMA_VERSION,
};
use crate::fs_safe::canonical_json_sha256;
use crate::portfolio::{
    build_benchmark_risk_policy, build_prompt_cycle_context, CausalFillRecord, PortfolioLedger,
};
use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use quant_agent::benchmark::{
    evaluate_benchmark, BenchmarkInput, BenchmarkReport, TraderBenchmarkReport, TraderSession,
    NET_RETURN_CONSISTENCY_TOL,
};
use quant_agent::mandate::Mandate;
use quant_agent::templates::ParsedTemplate;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayVerificationReport {
    pub verified: bool,
    pub reproducibility_mode: String,
    pub reproducibility_note: String,
    pub dataset_id: String,
    pub dataset_manifest_sha256: String,
    pub mandate: Mandate,
    pub template_slug: String,
    pub template_sha256: String,
    pub sessions_verified: usize,
    pub mcp_tool_calls_verified: usize,
    pub benchmark_report: BenchmarkReport,
    pub approval: String,
    pub eligible_for_promotion: bool,
}

/// Computes the canonical SHA-256 of an entire ordered MCP tool-call transcript.
pub fn compute_mcp_trace_sha256(entries: &[McpToolTraceEntry]) -> Result<String> {
    let val = serde_json::to_value(entries).context("failed serializing MCP trace")?;
    Ok(canonical_json_sha256(&val))
}

/// Re-executes a recorded MCP tool-call trace offline against a fresh `ControlledMcpServer`
/// and fails closed if any tool name, argument, error flag, or canonical `response_sha256` differs.
pub fn verify_mcp_trace_against_dataset(
    dataset: Arc<DatasetPack>,
    mandate: Mandate,
    template: &ParsedTemplate,
    agent_id: &str,
    as_of_session: NaiveDate,
    recorded_trace: &[McpToolTraceEntry],
) -> Result<()> {
    let fresh =
        ControlledMcpServer::new(dataset, mandate, template.clone(), agent_id, as_of_session)?;
    for (idx, expected) in recorded_trace.iter().enumerate() {
        ensure!(
            expected.seq == idx,
            "MCP trace seq mismatch at index {idx}: got {}",
            expected.seq
        );
        ensure!(
            expected.as_of_session == as_of_session.to_string(),
            "MCP trace as_of_session mismatch at seq {idx}: expected `{as_of_session}`, got `{}`",
            expected.as_of_session
        );
        let replayed = fresh.dispatch_tool_call(&expected.tool_name, expected.arguments.clone());
        ensure!(
            replayed.is_error == expected.is_error
                && replayed.trace.response_sha256 == expected.response_sha256
                && replayed.trace.response_bytes_len == expected.response_bytes_len
                && replayed.trace.queried_symbols == expected.queried_symbols,
            "MCP replay drift at seq {idx} (`{}` on `{as_of_session}`): expected response_sha256 `{}`, recomputed `{}`",
            expected.tool_name,
            expected.response_sha256,
            replayed.trace.response_sha256
        );
    }
    Ok(())
}

/// Strictly offline deterministic replay of a recorded `ArmTrialTranscript` against the frozen
/// `DatasetPack`. Verifies `inputs.sha256`, top-level metadata, every MCP `response_sha256`,
/// every session execution field, `decision_sha256`, `benchmark_input`, and full 1x/2x report.
pub fn replay_arm_transcript(
    dataset: Arc<DatasetPack>,
    transcript: &ArmTrialTranscript,
    template: &ParsedTemplate,
) -> Result<ReplayVerificationReport> {
    ensure!(
        transcript.schema_version == TRANSCRIPT_SCHEMA_VERSION,
        "unsupported transcript schema_version `{}`",
        transcript.schema_version
    );
    ensure!(
        transcript.reproducibility_mode == "fresh_real_ai_inference",
        "unsupported transcript reproducibility_mode `{}`",
        transcript.reproducibility_mode
    );
    ensure!(
        transcript.trial_index >= 1,
        "transcript trial_index must be >= 1"
    );
    ensure!(
        !transcript.requested_model.trim().is_empty()
            && !transcript.requested_model.chars().any(char::is_control),
        "transcript requested_model must be non-empty without control characters"
    );
    ensure!(
        transcript.dataset_id == dataset.manifest.dataset_id
            && transcript.dataset_manifest_sha256 == dataset.dataset_manifest_sha256,
        "transcript dataset binding mismatch: transcript=({}, {}), dataset=({}, {})",
        transcript.dataset_id,
        transcript.dataset_manifest_sha256,
        dataset.manifest.dataset_id,
        dataset.dataset_manifest_sha256
    );
    ensure!(
        transcript.template_slug == template.slug
            && transcript.template_version == template.version
            && transcript.template_sha256 == template.content_sha256,
        "template identity mismatch: transcript=({} {} {}), provided=({} {} {})",
        transcript.template_slug,
        transcript.template_version,
        transcript.template_sha256,
        template.slug,
        template.version,
        template.content_sha256
    );
    if let Some(tpl_mandate) = Mandate::from_slug(&template.slug) {
        ensure!(
            transcript.mandate == tpl_mandate,
            "transcript mandate `{}` does not match template `{}` mandate `{}`",
            transcript.mandate.canonical_slug(),
            template.slug,
            tpl_mandate.canonical_slug()
        );
    }
    ensure!(
        (transcript.one_side_friction_bps - dataset.manifest.cost_schedule.total_one_side_bps())
            .abs()
            <= 1e-12,
        "transcript friction schedule differs from dataset manifest"
    );
    ensure!(
        transcript.approval == "unproven" && !transcript.eligible_for_promotion,
        "transcript has invalid promotion metadata"
    );
    ensure!(
        transcript.benchmark_report.traders.len() == 1,
        "transcript benchmark_report must contain exactly 1 trader entry (got {})",
        transcript.benchmark_report.traders.len()
    );
    ensure!(
        transcript.benchmark_input.traders.len() == 1,
        "transcript benchmark_input must contain exactly 1 trader series (got {})",
        transcript.benchmark_input.traders.len()
    );

    let pairs = dataset.causal_pairs();
    ensure!(
        transcript.sessions.len() == pairs.len() && transcript.trace_days.len() == pairs.len(),
        "transcript session count ({}) does not match dataset causal pairs ({})",
        transcript.sessions.len(),
        pairs.len()
    );

    let risk_policy = build_benchmark_risk_policy(template)?;
    let mut ledger = PortfolioLedger::new(transcript.starting_cash_usd)?;
    let agent_id = format!(
        "bench_{}_t{}",
        transcript.mandate.canonical_slug(),
        transcript.trial_index
    );

    let mut total_mcp_calls = 0usize;
    let mut recomputed_sessions = Vec::with_capacity(pairs.len());

    for (idx, ((decision_session, fill_session), recorded)) in
        pairs.iter().zip(&transcript.sessions).enumerate()
    {
        let decision_str = decision_session.to_string();
        let fill_str = fill_session.to_string();
        ensure!(
            recorded.decision_session == decision_str && recorded.fill_session == fill_str,
            "session date alignment mismatch at index {idx}"
        );
        ensure!(
            recorded.inference.as_of_session == decision_str
                && recorded.inference.requested_model == transcript.requested_model
                && option_float_close(
                    recorded.inference.temperature,
                    transcript.temperature,
                    1e-12
                )
                && recorded.inference.seed == transcript.seed,
            "session inference metadata mismatch at `{decision_session}`"
        );
        verify_mcp_trace_against_dataset(
            Arc::clone(&dataset),
            transcript.mandate,
            template,
            &agent_id,
            *decision_session,
            &recorded.inference.mcp_trace,
        )?;
        total_mcp_calls += recorded.inference.mcp_trace.len();

        let snap = dataset.snapshot_for(*decision_session)?;
        ensure!(
            recorded.as_of_utc == snap.as_of_utc,
            "session as_of_utc mismatch on `{decision_session}`"
        );
        let account = ledger.to_account_snapshot(
            &dataset,
            *decision_session,
            &snap.as_of_utc,
            risk_policy.allow_short,
            risk_policy.allow_margin,
        )?;
        let prompt_ctx = build_prompt_cycle_context(
            &dataset,
            template,
            &risk_policy,
            &account,
            &agent_id,
            *decision_session,
            transcript.trial_index,
        );

        let recomputed = evaluate_and_execute_session(
            &dataset,
            transcript.mandate,
            template,
            &risk_policy,
            &mut ledger,
            &prompt_ctx,
            *decision_session,
            *fill_session,
            snap,
            recorded.inference.clone(),
        )?;

        verify_session_record_match(&recomputed, recorded, &transcript.trace_days[idx])?;
        recomputed_sessions.push(recomputed.session);
    }

    let recomputed_input = build_benchmark_input(&dataset, transcript.mandate, recomputed_sessions);
    ensure!(
        benchmark_inputs_close(&recomputed_input, &transcript.benchmark_input),
        "recomputed benchmark_input differs from recorded transcript benchmark_input"
    );

    let recomputed_report = evaluate_benchmark(&recomputed_input)?;
    ensure!(
        !recomputed_report.auto_promotion_allowed
            && !transcript.benchmark_report.auto_promotion_allowed,
        "benchmark_report auto_promotion_allowed must be false"
    );
    ensure!(
        benchmark_reports_close(&recomputed_report, &transcript.benchmark_report),
        "recomputed benchmark_report differs from recorded transcript benchmark_report"
    );

    Ok(ReplayVerificationReport {
        verified: true,
        reproducibility_mode: "deterministic_transcript_replay".to_owned(),
        reproducibility_note: "Verified frozen dataset inputs.sha256, byte-exact controlled MCP tool outputs, Stage A/Mandate/Dexter gates, next-open fills, 1x/2x costs, full session accounting, and decision_sha256. Replaying recorded transcripts audits MCP determinism and downstream accounting; it does NOT prove independent LLM regeneration."
            .to_owned(),
        dataset_id: dataset.manifest.dataset_id.clone(),
        dataset_manifest_sha256: dataset.dataset_manifest_sha256.clone(),
        mandate: transcript.mandate,
        template_slug: template.slug.clone(),
        template_sha256: template.content_sha256.clone(),
        sessions_verified: pairs.len(),
        mcp_tool_calls_verified: total_mcp_calls,
        benchmark_report: recomputed_report,
        approval: "unproven".to_owned(),
        eligible_for_promotion: false,
    })
}

fn verify_session_record_match(
    recomputed: &SessionExecutionRecord,
    recorded: &SessionExecutionRecord,
    trace_day: &crate::execution::TraceDay,
) -> Result<()> {
    ensure!(
        recomputed.mcp_trace_sha256 == recorded.mcp_trace_sha256,
        "MCP trace SHA-256 mismatch on `{}`",
        recomputed.decision_session
    );
    ensure!(
        recomputed.decision_sha256 == recorded.decision_sha256
            && recomputed.decision_sha256 == trace_day.decision_sha256,
        "decision_sha256 drift on `{}`: recorded `{}`, recomputed `{}`",
        recomputed.fill_session,
        recorded.decision_sha256,
        recomputed.decision_sha256
    );
    ensure!(
        recomputed.as_of_utc == recorded.as_of_utc
            && recomputed.queried_symbols == recorded.queried_symbols
            && recomputed.proposed_orders == recorded.proposed_orders
            && recomputed.approved_orders == recorded.approved_orders
            && recomputed.rejected_orders == recorded.rejected_orders
            && recomputed.dexter_passed == recorded.dexter_passed
            && float_close(
                recomputed.dexter_grounding_score,
                recorded.dexter_grounding_score,
                1e-9
            )
            && float_close(
                recomputed.dexter_max_rel_error_pct,
                recorded.dexter_max_rel_error_pct,
                1e-9
            )
            && fills_close(&recomputed.fills, &recorded.fills)
            && float_close(recomputed.start_equity_usd, recorded.start_equity_usd, 1e-6)
            && float_close(recomputed.ending_cash_usd, recorded.ending_cash_usd, 1e-6)
            && float_close(
                recomputed.ending_equity_1x_usd,
                recorded.ending_equity_1x_usd,
                1e-6
            ),
        "session execution field tamper/drift detected on `{}`",
        recomputed.fill_session
    );
    ensure!(
        sessions_close(&recomputed.session, &recorded.session)
            && sessions_close(&recomputed.session, &trace_day.session),
        "TraderSession drift on `{}`",
        recomputed.fill_session
    );
    Ok(())
}

fn float_close(a: f64, b: f64, tol: f64) -> bool {
    a.is_finite() && b.is_finite() && (a - b).abs() <= tol
}

fn option_float_close(a: Option<f64>, b: Option<f64>, tol: f64) -> bool {
    match (a, b) {
        (Some(x), Some(y)) => float_close(x, y, tol),
        (None, None) => true,
        _ => false,
    }
}

fn fills_close(a: &[CausalFillRecord], b: &[CausalFillRecord]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.fill_session == y.fill_session
                && x.symbol == y.symbol
                && x.side == y.side
                && x.trigger == y.trigger
                && float_close(x.quantity, y.quantity, 1e-9)
                && float_close(x.fill_price, y.fill_price, 1e-6)
                && float_close(x.notional_usd, y.notional_usd, 1e-6)
                && float_close(x.friction_1x_usd, y.friction_1x_usd, 1e-6)
        })
}

fn sessions_close(a: &TraderSession, b: &TraderSession) -> bool {
    a.date == b.date
        && float_close(a.gross_return, b.gross_return, NET_RETURN_CONSISTENCY_TOL)
        && float_close(a.friction_cost, b.friction_cost, NET_RETURN_CONSISTENCY_TOL)
        && option_float_close(
            a.reported_net_return,
            b.reported_net_return,
            NET_RETURN_CONSISTENCY_TOL,
        )
}

fn benchmark_inputs_close(a: &BenchmarkInput, b: &BenchmarkInput) -> bool {
    a.benchmark_symbol == b.benchmark_symbol
        && a.benchmark_return_basis == b.benchmark_return_basis
        && a.evaluation_mode == b.evaluation_mode
        && a.predeclared_at == b.predeclared_at
        && a.source_id == b.source_id
        && a.verification_ref == b.verification_ref
        && a.spy_sessions.len() == b.spy_sessions.len()
        && a.spy_sessions
            .iter()
            .zip(&b.spy_sessions)
            .all(|(x, y)| x.date == y.date && float_close(x.total_return, y.total_return, 1e-12))
        && a.traders.len() == b.traders.len()
        && a.traders.iter().zip(&b.traders).all(|(x, y)| {
            x.trader_id == y.trader_id
                && x.sessions.len() == y.sessions.len()
                && x.sessions
                    .iter()
                    .zip(&y.sessions)
                    .all(|(sx, sy)| sessions_close(sx, sy))
        })
}

fn trader_reports_close(a: &TraderBenchmarkReport, b: &TraderBenchmarkReport) -> bool {
    a.mandate == b.mandate
        && a.trader_id == b.trader_id
        && a.start_date == b.start_date
        && a.end_date == b.end_date
        && a.sample_count == b.sample_count
        && a.calendar_span_days == b.calendar_span_days
        && a.min_sessions_required == b.min_sessions_required
        && a.min_calendar_days_required == b.min_calendar_days_required
        && float_close(
            a.spy_compounded_return_pct,
            b.spy_compounded_return_pct,
            1e-9,
        )
        && float_close(
            a.gross_compounded_return_pct,
            b.gross_compounded_return_pct,
            1e-9,
        )
        && float_close(
            a.net_compounded_return_pct,
            b.net_compounded_return_pct,
            1e-9,
        )
        && float_close(
            a.stress_2x_compounded_return_pct,
            b.stress_2x_compounded_return_pct,
            1e-9,
        )
        && float_close(a.net_excess_pct_pts, b.net_excess_pct_pts, 1e-9)
        && float_close(a.stress_2x_excess_pct_pts, b.stress_2x_excess_pct_pts, 1e-9)
        && float_close(a.spy_max_drawdown_pct, b.spy_max_drawdown_pct, 1e-9)
        && float_close(a.net_max_drawdown_pct, b.net_max_drawdown_pct, 1e-9)
        && float_close(
            a.stress_2x_max_drawdown_pct,
            b.stress_2x_max_drawdown_pct,
            1e-9,
        )
        && float_close(
            a.net_drawdown_delta_pct_pts,
            b.net_drawdown_delta_pct_pts,
            1e-9,
        )
        && float_close(a.sum_daily_friction_bps, b.sum_daily_friction_bps, 1e-9)
        && float_close(a.avg_daily_friction_bps, b.avg_daily_friction_bps, 1e-9)
        && float_close(
            a.compounded_friction_drag_pct_pts,
            b.compounded_friction_drag_pct_pts,
            1e-9,
        )
        && float_close(
            a.stress_2x_friction_drag_pct_pts,
            b.stress_2x_friction_drag_pct_pts,
            1e-9,
        )
        && a.beats_spy_net_1x == b.beats_spy_net_1x
        && a.beats_spy_net_2x_stress == b.beats_spy_net_2x_stress
        && a.respects_drawdown_guard == b.respects_drawdown_guard
        && a.eligible_offline == b.eligible_offline
        && a.ineligibility_reasons == b.ineligibility_reasons
        && a.verdict == b.verdict
}

fn benchmark_reports_close(a: &BenchmarkReport, b: &BenchmarkReport) -> bool {
    a.check_kind == b.check_kind
        && a.auto_promotion_allowed == b.auto_promotion_allowed
        && a.benchmark_symbol == b.benchmark_symbol
        && a.evaluation_mode == b.evaluation_mode
        && a.predeclared_at == b.predeclared_at
        && a.source_id == b.source_id
        && a.verification_ref == b.verification_ref
        && a.both_system_traders_present == b.both_system_traders_present
        && a.all_traders_conditional_offline_outperformed
            == b.all_traders_conditional_offline_outperformed
        && a.disclaimer == b.disclaimer
        && a.traders.len() == b.traders.len()
        && a.traders
            .iter()
            .zip(&b.traders)
            .all(|(x, y)| trader_reports_close(x, y))
}
