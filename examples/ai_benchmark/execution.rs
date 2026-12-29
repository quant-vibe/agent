//! Deterministic causal validation (MCP provenance + Stage A risk + Mandate veto + Dexter <= 1.0%),
//! next-open execution driver (1x and 2x friction), and benchmark evaluation.

use crate::ai_client::{
    is_reasoning_model, run_session_inference, AiClientConfig, SessionInferenceOutput,
};
use crate::controlled_mcp::{ControlledMcpServer, McpToolTraceEntry};
use crate::dataset::{parse_rfc3339_utc, DatasetPack, SessionSnapshot};
use crate::fs_safe::canonical_json_sha256;
use crate::mandate_scope::mandate_entry_veto;
use crate::portfolio::{
    build_benchmark_risk_policy, build_point_in_time_eval_maps, build_prompt_cycle_context,
    check_intraday_bracket_exit, check_opening_gap_bracket_exit, CausalFillRecord,
    OrderRejectionRecord, PortfolioLedger, EPSILON,
};
use crate::replay::compute_mcp_trace_sha256;
use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use quant_agent::adapters::{parse_adapter_decision_json, CycleContext};
use quant_agent::benchmark::{
    evaluate_benchmark, BenchmarkInput, BenchmarkReport, TraderSeriesInput, TraderSession,
};
use quant_agent::broker::MarketClock;
use quant_agent::decimal::FixedDecimal;
use quant_agent::dexter::verify_execution_grounding;
use quant_agent::mandate::Mandate;
use quant_agent::permission::{MarketSession, ScheduleMode};
use quant_agent::risk::{
    evaluate_order_batch_with_context, AssetType, OrderIntent, OrderSide, OrderType,
    RiskEvalContext, RiskPolicy,
};
use quant_agent::symbols::canonicalize_symbol;
use quant_agent::templates::ParsedTemplate;
use quant_agent::wire::GroundTruthPackProto;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const TRANSCRIPT_SCHEMA_VERSION: &str = "controlled-mcp-transcript-v1";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionExecutionRecord {
    pub decision_session: String,
    pub fill_session: String,
    pub as_of_utc: String,
    pub mcp_trace_sha256: String,
    pub queried_symbols: Vec<String>,
    pub proposed_orders: usize,
    pub approved_orders: usize,
    pub rejected_orders: Vec<OrderRejectionRecord>,
    pub dexter_passed: bool,
    pub dexter_grounding_score: f64,
    pub dexter_max_rel_error_pct: f64,
    pub fills: Vec<CausalFillRecord>,
    pub start_equity_usd: f64,
    pub ending_cash_usd: f64,
    pub ending_equity_1x_usd: f64,
    pub session: TraderSession,
    pub decision_sha256: String,
    pub inference: SessionInferenceOutput,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceDay {
    pub session: TraderSession,
    pub decision_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmTrialTranscript {
    pub schema_version: String,
    pub reproducibility_mode: String,
    pub trial_index: usize,
    pub dataset_id: String,
    pub dataset_manifest_sha256: String,
    pub mandate: Mandate,
    pub template_slug: String,
    pub template_version: String,
    pub template_sha256: String,
    pub starting_cash_usd: f64,
    pub one_side_friction_bps: f64,
    pub requested_model: String,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub sessions: Vec<SessionExecutionRecord>,
    pub trace_days: Vec<TraceDay>,
    pub benchmark_input: BenchmarkInput,
    pub benchmark_report: BenchmarkReport,
    pub approval: String,
    pub eligible_for_promotion: bool,
}

/// Runs one complete fresh real-AI-API trial for a single desk arm across every causal session
/// pair in `dataset`, forcing the model to retrieve all market data via `ControlledMcpServer`.
#[allow(clippy::too_many_arguments)]
pub async fn run_arm_trial(
    client: &reqwest::Client,
    endpoint: &str,
    ai_cfg: &AiClientConfig,
    dataset: Arc<DatasetPack>,
    mandate: Mandate,
    template: &ParsedTemplate,
    starting_cash_usd: f64,
    trial_index: usize,
) -> Result<ArmTrialTranscript> {
    let risk_policy = build_benchmark_risk_policy(template)?;
    let mut ledger = PortfolioLedger::new(starting_cash_usd)?;
    let pairs = dataset.causal_pairs();
    let mut sessions = Vec::with_capacity(pairs.len());
    let mut trace_days = Vec::with_capacity(pairs.len());
    let mut trader_sessions = Vec::with_capacity(pairs.len());
    let agent_id = format!("bench_{}_t{}", mandate.canonical_slug(), trial_index);

    for (decision_session, fill_session) in pairs {
        let snap = dataset.snapshot_for(decision_session)?;
        let account = ledger.to_account_snapshot(
            &dataset,
            decision_session,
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
            decision_session,
            trial_index,
        );
        let mcp = ControlledMcpServer::new(
            Arc::clone(&dataset),
            mandate,
            template.clone(),
            agent_id.clone(),
            decision_session,
        )?;
        let inference =
            run_session_inference(client, endpoint, ai_cfg, &prompt_ctx, &mcp, &snap.as_of_utc)
                .await
                .with_context(|| {
                    format!(
                        "AI inference failed for `{}` trial {trial_index} on `{decision_session}`",
                        mandate.canonical_slug()
                    )
                })?;

        let exec = evaluate_and_execute_session(
            &dataset,
            mandate,
            template,
            &risk_policy,
            &mut ledger,
            &prompt_ctx,
            decision_session,
            fill_session,
            snap,
            inference,
        )?;
        trace_days.push(TraceDay {
            session: exec.session.clone(),
            decision_sha256: exec.decision_sha256.clone(),
        });
        trader_sessions.push(exec.session.clone());
        sessions.push(exec);
    }

    let benchmark_input = build_benchmark_input(&dataset, mandate, trader_sessions);
    let benchmark_report = evaluate_benchmark(&benchmark_input)
        .context("quant_agent::benchmark::evaluate_benchmark failed")?;
    let effective_temperature = if is_reasoning_model(&ai_cfg.model) {
        None
    } else {
        ai_cfg.temperature
    };

    Ok(ArmTrialTranscript {
        schema_version: TRANSCRIPT_SCHEMA_VERSION.to_owned(),
        reproducibility_mode: "fresh_real_ai_inference".to_owned(),
        trial_index,
        dataset_id: dataset.manifest.dataset_id.clone(),
        dataset_manifest_sha256: dataset.dataset_manifest_sha256.clone(),
        mandate,
        template_slug: template.slug.clone(),
        template_version: template.version.clone(),
        template_sha256: template.content_sha256.clone(),
        starting_cash_usd,
        one_side_friction_bps: dataset.manifest.cost_schedule.total_one_side_bps(),
        requested_model: ai_cfg.model.clone(),
        temperature: effective_temperature,
        seed: ai_cfg.seed,
        sessions,
        trace_days,
        benchmark_input,
        benchmark_report,
        approval: "unproven".to_owned(),
        eligible_for_promotion: false,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_and_execute_session(
    dataset: &DatasetPack,
    mandate: Mandate,
    template: &ParsedTemplate,
    risk_policy: &RiskPolicy,
    ledger: &mut PortfolioLedger,
    prompt_ctx: &CycleContext,
    decision_session: NaiveDate,
    fill_session: NaiveDate,
    snap: &SessionSnapshot,
    inference: SessionInferenceOutput,
) -> Result<SessionExecutionRecord> {
    let start_equity = ledger.mark_equity(dataset, decision_session)?;
    ensure!(
        start_equity.is_finite() && start_equity > 0.0,
        "portfolio equity became non-positive ({start_equity}) on `{decision_session}`"
    );
    let mcp_trace_sha256 = compute_mcp_trace_sha256(&inference.mcp_trace)?;
    let queried_symbols = collect_queried_symbols(&inference.mcp_trace);
    let (live_quotes, spot_prices, asset_specs, gt_packs, desk_cards) =
        build_point_in_time_eval_maps(dataset, mandate, risk_policy, decision_session, snap);
    let eval_now_utc = parse_rfc3339_utc(&snap.as_of_utc, "snapshot.as_of_utc")?;

    let mut rejected = Vec::new();
    let mut approved_orders: Vec<OrderIntent> = Vec::new();
    let mut proposed_count = 0usize;
    let mut dexter_passed = true;
    let mut dexter_grounding_score = 1.0;
    let mut dexter_max_rel_error_pct = 0.0;

    let mut parse_ctx = prompt_ctx.clone();
    parse_ctx.ground_truth = gt_packs.clone();

    match parse_adapter_decision_json(
        &inference.final_assistant_text,
        &parse_ctx,
        "controlled_mcp_benchmark",
    ) {
        Err(parse_err) => rejected.push(OrderRejectionRecord {
            symbol: "*".to_owned(),
            side: "NONE".to_owned(),
            code: "DECISION_PARSE_ERROR".to_owned(),
            reason: parse_err.to_string(),
        }),
        Ok(parsed) => {
            proposed_count = parsed.orders.len();
            let universe_set: BTreeSet<&str> = dataset
                .manifest
                .universe
                .iter()
                .map(String::as_str)
                .collect();
            let mut mcp_validated = Vec::new();
            for ord in parsed.orders {
                let canon = canonicalize_symbol(&ord.symbol);
                if ord.asset_type == AssetType::Option {
                    rejected.push(reject_rec(
                        canon,
                        ord.side,
                        "UNSUPPORTED_OPTION_FILL_SIM",
                        "Controlled equity/ETF benchmark simulator rejects option executions",
                    ));
                } else if !universe_set.contains(canon.as_str()) {
                    rejected.push(reject_rec(
                        canon,
                        ord.side,
                        "OUTSIDE_FROZEN_UNIVERSE",
                        "Order symbol is outside the frozen dataset universe",
                    ));
                } else if !queried_symbols.contains(&canon) {
                    rejected.push(reject_rec(
                        canon,
                        ord.side,
                        "MCP_PROVENANCE_REQUIRED",
                        "Symbol was never fetched via a successful controlled MCP tool call in this session",
                    ));
                } else {
                    mcp_validated.push(ord);
                }
            }

            if !mcp_validated.is_empty() {
                let clock = MarketClock::from_session(
                    snap.as_of_utc.clone(),
                    MarketSession::Regular,
                    ScheduleMode::Hours23_5,
                    snap.as_of_utc.clone(),
                    snap.as_of_utc.clone(),
                );
                let empty_opts = BTreeMap::new();
                let inv_flags = crate::portfolio::build_instrument_inverse_flags(
                    dataset,
                    snap,
                    &gt_packs,
                    &desk_cards,
                );
                let eval_ctx = RiskEvalContext {
                    now_utc: eval_now_utc,
                    open_orders: &[],
                    agent_order_prefix: None,
                    market_clock: Some(&clock),
                    asset_specs: &asset_specs,
                    live_quotes: &live_quotes,
                    daily_stats: None,
                    kill_switch_active: false,
                    kill_switch_allow_risk_reducing: true,
                    is_live: true,
                    managed_symbols_allowlist: None,
                    schedule_mode: ScheduleMode::Hours23_5,
                    broker_supports_bracket_orders: true,
                    wash_sale_cooldowns: &[],
                    wash_sale_history_unavailable: false,
                    same_session_closed: &[],
                    require_live_option_quotes: false,
                    market_cycle: None,
                    option_contracts: &empty_opts,
                    quotes: None,
                    ground_truth: Some(&gt_packs),
                    desk_cards: Some(&desk_cards),
                    instrument_inverse_flags: &inv_flags,
                    ground_truth_unavailable: false,
                    ..Default::default()
                };

                // Fixed-point Stage A + Mandate evaluation matching src/risk.rs::evaluate_for_mandate:
                // if an approved order is vetoed by Mandate, remove it and re-run Stage A on the
                // remaining orders so vetoed entries NEVER starve valid later orders' buying power,
                // gross leverage, or max_orders_per_cycle budgets!
                let (mandate_passed, stage_and_mandate_rejections) =
                    evaluate_stage_a_with_mandate_rollback(
                        mandate,
                        risk_policy,
                        &prompt_ctx.account,
                        &spot_prices,
                        mcp_validated,
                        &eval_ctx,
                        ledger,
                    );
                rejected.extend(stage_and_mandate_rejections);

                if !mandate_passed.is_empty() {
                    let traded_syms: Vec<String> =
                        mandate_passed.iter().map(|o| o.symbol.clone()).collect();
                    let pack_vec: Vec<GroundTruthPackProto> = gt_packs.values().cloned().collect();
                    let dexter = verify_execution_grounding(
                        &parsed.cited_metrics,
                        &pack_vec,
                        &traded_syms,
                        &parsed.run_analysis.reviewed_investments,
                        eval_now_utc,
                    );
                    dexter_passed = dexter.passed;
                    dexter_grounding_score = dexter.grounding_score;
                    dexter_max_rel_error_pct = dexter.max_rel_error_pct;
                    if dexter.passed {
                        approved_orders = mandate_passed;
                    } else {
                        let summary = dexter
                            .mismatches
                            .iter()
                            .map(|m| format!("{}: {}", m.key, m.reason))
                            .collect::<Vec<_>>()
                            .join("; ");
                        for ord in mandate_passed {
                            rejected.push(reject_rec(
                                ord.symbol,
                                ord.side,
                                "DEXTER_GROUNDING_FAILED",
                                if summary.is_empty() {
                                    "Dexter <= 1.0% numerical grounding gate failed"
                                } else {
                                    &summary
                                },
                            ));
                        }
                    }
                }
            }
        }
    }

    let (fills, session_friction_usd) = execute_causal_next_open_and_brackets(
        dataset,
        risk_policy,
        ledger,
        fill_session,
        &approved_orders,
        &mut rejected,
    )?;

    let gross_end_equity = ledger.mark_equity(dataset, fill_session)?;
    let gross_return = (gross_end_equity - start_equity) / start_equity;
    let friction_cost = session_friction_usd / start_equity;
    ledger.cash_usd -= session_friction_usd;
    let net_end_equity = gross_end_equity - session_friction_usd;
    if net_end_equity > ledger.peak_equity_usd {
        ledger.peak_equity_usd = net_end_equity;
    }
    // Preserve prior-close equity so the next decision session's Stage A daily drawdown circuit
    // breaker compares `net_end_equity` against `start_equity` (not against itself).
    ledger.prev_close_equity_usd = start_equity;

    let trader_session = TraderSession {
        date: fill_session.to_string(),
        gross_return,
        friction_cost,
        reported_net_return: Some(gross_return - friction_cost),
    };
    let decision_canonical = json!({
        "decision_session": decision_session.to_string(),
        "fill_session": fill_session.to_string(),
        "as_of_utc": snap.as_of_utc,
        "mandate": mandate.canonical_slug(),
        "template_sha256": template.content_sha256,
        "requested_model": inference.requested_model,
        "mcp_trace_sha256": mcp_trace_sha256,
        "proposed_orders": proposed_count,
        "approved_orders": approved_orders,
        "rejected_orders": rejected,
        "dexter_passed": dexter_passed,
        "fills": fills,
        "gross_return": gross_return,
        "friction_cost": friction_cost,
        "ending_equity_1x_usd": net_end_equity,
    });
    let decision_sha256 = canonical_json_sha256(&decision_canonical);

    Ok(SessionExecutionRecord {
        decision_session: decision_session.to_string(),
        fill_session: fill_session.to_string(),
        as_of_utc: snap.as_of_utc.clone(),
        mcp_trace_sha256,
        queried_symbols: queried_symbols.into_iter().collect(),
        proposed_orders: proposed_count,
        approved_orders: approved_orders.len(),
        rejected_orders: rejected,
        dexter_passed,
        dexter_grounding_score,
        dexter_max_rel_error_pct,
        fills,
        start_equity_usd: start_equity,
        ending_cash_usd: ledger.cash_usd,
        ending_equity_1x_usd: net_end_equity,
        session: trader_session,
        decision_sha256,
        inference,
    })
}

fn evaluate_stage_a_with_mandate_rollback(
    mandate: Mandate,
    risk_policy: &RiskPolicy,
    account: &quant_agent::risk::AccountSnapshot,
    spot_prices: &BTreeMap<String, FixedDecimal>,
    initial_orders: Vec<OrderIntent>,
    eval_ctx: &RiskEvalContext<'_>,
    ledger: &PortfolioLedger,
) -> (Vec<OrderIntent>, Vec<OrderRejectionRecord>) {
    let min_rr = risk_policy.min_reward_risk_ratio;
    let mut candidate_batch = initial_orders;
    let mut mandate_rejections = Vec::new();

    loop {
        let stage_a = evaluate_order_batch_with_context(
            risk_policy,
            account,
            spot_prices,
            candidate_batch.clone(),
            eval_ctx,
        );
        let mut first_vetoed_id: Option<String> = None;
        for ord in &stage_a.approved {
            if !ledger.is_risk_reducing(ord) {
                let entry_px = ord
                    .limit_price
                    .or_else(|| spot_prices.get(&ord.symbol).copied())
                    .unwrap_or(FixedDecimal::ZERO);
                if let Some((code, reason)) =
                    mandate_entry_veto(mandate, ord, entry_px, min_rr, eval_ctx)
                {
                    mandate_rejections.push(reject_rec(ord.symbol.clone(), ord.side, code, reason));
                    first_vetoed_id = Some(ord.client_order_id.clone());
                    break;
                }
            }
        }
        if let Some(vetoed_id) = first_vetoed_id {
            let mut removed = false;
            candidate_batch.retain(|o| {
                if !removed && o.client_order_id == vetoed_id {
                    removed = true;
                    false
                } else {
                    true
                }
            });
            if !removed {
                // Fail closed instead of looping forever or returning the vetoed order as approved
                // if Stage A ever rewrote `client_order_id`.
                let mut all_rejections = mandate_rejections;
                for r in stage_a.rejected {
                    all_rejections.push(OrderRejectionRecord {
                        symbol: r.order.symbol,
                        side: r.order.side.as_wire_str().to_owned(),
                        code: r.code,
                        reason: r.reason,
                    });
                }
                for o in stage_a.approved {
                    if o.client_order_id != vetoed_id {
                        all_rejections.push(reject_rec(
                            o.symbol,
                            o.side,
                            "MANDATE_ROLLBACK_ID_MISMATCH",
                            "Order withheld because mandate rollback could not remove the vetoed client_order_id",
                        ));
                    }
                }
                return (Vec::new(), all_rejections);
            }
            if candidate_batch.is_empty() {
                return (Vec::new(), mandate_rejections);
            }
            continue;
        }

        let mut all_rejections = mandate_rejections;
        for r in stage_a.rejected {
            all_rejections.push(OrderRejectionRecord {
                symbol: r.order.symbol,
                side: r.order.side.as_wire_str().to_owned(),
                code: r.code,
                reason: r.reason,
            });
        }
        return (stage_a.approved, all_rejections);
    }
}

fn execute_causal_next_open_and_brackets(
    dataset: &DatasetPack,
    risk_policy: &RiskPolicy,
    ledger: &mut PortfolioLedger,
    fill_session: NaiveDate,
    approved_orders: &[OrderIntent],
    rejected: &mut Vec<OrderRejectionRecord>,
) -> Result<(Vec<CausalFillRecord>, f64)> {
    let one_side_rate = dataset.manifest.cost_schedule.total_one_side_bps() / 10_000.0;
    let max_gross_lev = risk_policy.max_gross_leverage.to_f64();
    let mut fills = Vec::new();
    let mut session_friction_usd = 0.0;

    // Record before Phase 1 mutates the ledger which orders were approved as risk-reducing exits
    // (which bypass opening bracket & mandate entry gates) so Phase 2 can never flip them into
    // unintended naked opposite-side entries if Phase 1 already closed the carried lot at open.
    let pre_phase1_risk_reducing: Vec<bool> = approved_orders
        .iter()
        .map(|ord| ord.reduce_only || ledger.is_risk_reducing(ord))
        .collect();

    // Phase 1 (Opening Auction — Carried GTC Brackets): evaluate carried gap-open stops/targets
    // BEFORE new orders so breached stops can never be erased or produce out-of-range fills.
    let carried_syms: Vec<String> = ledger.positions.keys().cloned().collect();
    for sym in carried_syms {
        let Some(pos) = ledger.positions.get(&sym).cloned() else {
            continue;
        };
        let Some(bar) = dataset.bar_on(&sym, fill_session) else {
            continue;
        };
        if let Some((exit_px, trigger_name)) = check_opening_gap_bracket_exit(&pos, bar.open) {
            let exit_side = if pos.quantity > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let exit_qty = pos.quantity.abs();
            let notional = exit_qty * exit_px;
            let friction = notional * one_side_rate;
            ledger.apply_trade(&sym, exit_side, exit_qty, exit_px, None, None);
            session_friction_usd += friction;
            fills.push(CausalFillRecord {
                fill_session: fill_session.to_string(),
                symbol: sym,
                side: exit_side.as_wire_str().to_owned(),
                quantity: exit_qty,
                fill_price: exit_px,
                notional_usd: notional,
                friction_1x_usd: friction,
                trigger: trigger_name.to_owned(),
            });
        }
    }

    // Phase 2 (Opening Auction — Approved Orders): enforce risk-reducing closure invariance,
    // free-cash / collateral, and gross-leverage caps at fill_session open.
    for (ord, &was_risk_reducing) in approved_orders.iter().zip(&pre_phase1_risk_reducing) {
        let sym = canonicalize_symbol(&ord.symbol);
        let Some(bar) = dataset.bar_on(&sym, fill_session) else {
            rejected.push(reject_rec(
                sym,
                ord.side,
                "MISSING_FILL_BAR",
                &format!("Missing execution bar on `{fill_session}`"),
            ));
            continue;
        };
        let qty = ord.quantity.to_f64();
        if !qty.is_finite() || qty <= 0.0 {
            continue;
        }
        let open_px = bar.open;
        let eligible_fill = match ord.order_type {
            OrderType::Market => true,
            OrderType::Limit => match (ord.side, ord.limit_price) {
                (OrderSide::Buy, Some(lim)) => lim.to_f64() + 1e-9 >= open_px,
                (OrderSide::Sell, Some(lim)) => lim.to_f64() - 1e-9 <= open_px,
                _ => false,
            },
            _ => false,
        };
        if !eligible_fill {
            rejected.push(reject_rec(
                sym,
                ord.side,
                "LIMIT_MISSED_AT_OPEN",
                &format!("Next-session open {open_px:.4} outside limit price"),
            ));
            continue;
        }

        let notional = qty * open_px;
        let friction = notional * one_side_rate;
        let existing_qty = ledger
            .positions
            .get(&sym)
            .map(|p| p.quantity)
            .unwrap_or(0.0);
        let signed_delta = match ord.side {
            OrderSide::Buy => qty,
            OrderSide::Sell => -qty,
        };
        let new_qty = existing_qty + signed_delta;

        if was_risk_reducing {
            let still_reduces = match ord.side {
                OrderSide::Sell => existing_qty > EPSILON && qty <= existing_qty + EPSILON,
                OrderSide::Buy => existing_qty < -EPSILON && qty <= (-existing_qty) + EPSILON,
            };
            if !still_reduces {
                rejected.push(reject_rec(
                    sym,
                    ord.side,
                    "RISK_REDUCING_POSITION_CLOSED_AT_OPEN",
                    "Risk-reducing exit skipped because an opening-gap bracket or prior fill already closed/reduced the position",
                ));
                continue;
            }
        }

        if ord.side == OrderSide::Sell
            && !risk_policy.allow_short
            && qty > existing_qty.max(0.0) + EPSILON
        {
            rejected.push(reject_rec(
                sym,
                ord.side,
                "SHORT_NOT_ALLOWED_AT_OPEN",
                "Sell quantity exceeds long position under long-only policy",
            ));
            continue;
        }

        // Collateral / free-cash / gross-leverage check whenever gross exposure increases.
        let gross_delta = (new_qty.abs() - existing_qty.abs()) * open_px;
        if gross_delta > EPSILON {
            let (open_equity, open_gross) =
                ledger.mark_equity_and_gross_at_open(dataset, fill_session)?;
            let net_open_equity = open_equity - session_friction_usd - friction;
            let projected_gross = open_gross + gross_delta;
            if !risk_policy.allow_margin && projected_gross > net_open_equity + 1e-6 {
                rejected.push(reject_rec(
                    sym,
                    ord.side,
                    "INSUFFICIENT_FREE_CASH_AT_OPEN",
                    "Insufficient unencumbered equity/collateral for next-open fill + friction without margin",
                ));
                continue;
            }
            if max_gross_lev.is_finite()
                && max_gross_lev > 0.0
                && projected_gross > net_open_equity.max(0.0) * max_gross_lev + 1e-6
            {
                rejected.push(reject_rec(
                    sym,
                    ord.side,
                    "MAX_GROSS_LEVERAGE_EXCEEDED_AT_OPEN",
                    "Projected gross exposure at next-session open exceeds max_gross_leverage",
                ));
                continue;
            }
        }

        let sl = ord.stop_loss_price.map(|p| p.to_f64());
        let tp = ord.take_profit_price.map(|p| p.to_f64());
        let bracket_crossed = match ord.side {
            OrderSide::Buy => sl.is_some_and(|s| open_px <= s) || tp.is_some_and(|t| open_px >= t),
            OrderSide::Sell => sl.is_some_and(|s| open_px >= s) || tp.is_some_and(|t| open_px <= t),
        };
        if bracket_crossed {
            rejected.push(reject_rec(
                sym,
                ord.side,
                "BRACKET_LEG_CROSSED_AT_OPEN",
                &format!("Next-session open {open_px:.4} already crossed bracket stop/target leg"),
            ));
            continue;
        }

        ledger.apply_trade(&sym, ord.side, qty, open_px, sl, tp);
        session_friction_usd += friction;
        fills.push(CausalFillRecord {
            fill_session: fill_session.to_string(),
            symbol: sym,
            side: ord.side.as_wire_str().to_owned(),
            quantity: qty,
            fill_price: open_px,
            notional_usd: notional,
            friction_1x_usd: friction,
            trigger: "next_session_open".to_owned(),
        });
    }

    // Phase 3 (Intraday): evaluate resting protective brackets strictly within `[low, high]`.
    let held_syms: Vec<String> = ledger.positions.keys().cloned().collect();
    for sym in held_syms {
        let Some(pos) = ledger.positions.get(&sym).cloned() else {
            continue;
        };
        let Some(bar) = dataset.bar_on(&sym, fill_session) else {
            continue;
        };
        if let Some((exit_px, trigger_name)) =
            check_intraday_bracket_exit(&pos, bar.open, bar.high, bar.low)
        {
            let exit_side = if pos.quantity > 0.0 {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let exit_qty = pos.quantity.abs();
            let notional = exit_qty * exit_px;
            let friction = notional * one_side_rate;
            ledger.apply_trade(&sym, exit_side, exit_qty, exit_px, None, None);
            session_friction_usd += friction;
            fills.push(CausalFillRecord {
                fill_session: fill_session.to_string(),
                symbol: sym,
                side: exit_side.as_wire_str().to_owned(),
                quantity: exit_qty,
                fill_price: exit_px,
                notional_usd: notional,
                friction_1x_usd: friction,
                trigger: trigger_name.to_owned(),
            });
        }
    }

    Ok((fills, session_friction_usd))
}

fn reject_rec(symbol: String, side: OrderSide, code: &str, reason: &str) -> OrderRejectionRecord {
    OrderRejectionRecord {
        symbol,
        side: side.as_wire_str().to_owned(),
        code: code.to_owned(),
        reason: reason.to_owned(),
    }
}

fn collect_queried_symbols(trace: &[McpToolTraceEntry]) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for entry in trace {
        if !entry.is_error {
            for sym in &entry.queried_symbols {
                set.insert(canonicalize_symbol(sym));
            }
        }
    }
    set
}

pub(crate) fn build_benchmark_input(
    dataset: &DatasetPack,
    mandate: Mandate,
    sessions: Vec<TraderSession>,
) -> BenchmarkInput {
    BenchmarkInput {
        benchmark_symbol: dataset.manifest.benchmark_symbol.clone(),
        benchmark_return_basis: dataset.manifest.benchmark_return_basis,
        evaluation_mode: dataset.manifest.evaluation_mode,
        predeclared_at: dataset.manifest.predeclared_at.clone(),
        source_id: dataset.manifest.source_id.clone(),
        verification_ref: dataset.manifest.verification_ref.clone(),
        spy_sessions: dataset.spy_sessions.clone(),
        traders: vec![TraderSeriesInput {
            trader_id: mandate.canonical_slug().to_owned(),
            sessions,
        }],
    }
}
