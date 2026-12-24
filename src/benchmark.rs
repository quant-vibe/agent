//! Conditional offline net-vs-SPY comparison for QuantVibe's two system
//! traders (`system-short-term-alpha` and `system-long-term-player`).
//!
//! Strictly offline: zero network/LLM calls, zero file mutations (stdout only),
//! zero invented trades or profits, and zero auto-execution or auto-promotion.
//! Passing is a conditional offline research result on human-supplied series—
//! never proof of true/future OOS performance or a promise to beat SPY.

use crate::config::DEFAULT_BENCHMARK_SYMBOL;
use crate::mandate::Mandate;
use crate::symbols::canonicalize_symbol;
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, NaiveDate, Weekday};
use clap::Args;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::{fs, path::PathBuf};

pub const SHORT_TERM_MIN_SESSIONS: usize = 63;
pub const SHORT_TERM_MIN_CALENDAR_DAYS: i64 = 84;
pub const LONG_TERM_MIN_SESSIONS: usize = 252;
pub const LONG_TERM_MIN_CALENDAR_DAYS: i64 = 350;
pub const MAX_SESSION_GAP_CALENDAR_DAYS: i64 = 5;
pub const MIN_SPY_DAILY_RETURN: f64 = -0.50;
pub const MAX_SPY_DAILY_RETURN: f64 = 0.50;
pub const MIN_GROSS_DAILY_RETURN: f64 = -0.999_999;
pub const MAX_GROSS_DAILY_RETURN: f64 = 2.0;
pub const MAX_DAILY_FRICTION_COST: f64 = 0.50;
pub const NET_RETURN_CONSISTENCY_TOL: f64 = 1e-9;
pub const MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS: f64 = 5.0;
pub const RUIN_DRAWDOWN_PCT: f64 = 50.0;
pub const BENCHMARK_DISCLAIMER: &str = "Conditional offline check on human-supplied series only. \
    Does not authenticate external ledgers, does not prove true or future out-of-sample \
    performance, never promises SPY outperformance, and never auto-promotes or executes trades.";

#[derive(Debug, Args, Clone)]
pub struct BenchmarkArgs {
    /// Path to offline JSON file with frozen matched SPY total-return and trader daily series
    #[arg(long)]
    pub input: PathBuf,
    /// Emit canonical JSON report to stdout instead of human-readable summary
    #[arg(long, default_value_t = false)]
    pub json: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkReturnBasis {
    TotalReturn,
    PriceOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationMode {
    PredeclaredOutOfSample,
    Retrospective,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpySession {
    pub date: String,
    pub total_return: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraderSession {
    pub date: String,
    pub gross_return: f64,
    pub friction_cost: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_net_return: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraderSeriesInput {
    pub trader_id: String,
    pub sessions: Vec<TraderSession>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchmarkInput {
    pub benchmark_symbol: String,
    pub benchmark_return_basis: BenchmarkReturnBasis,
    pub evaluation_mode: EvaluationMode,
    pub predeclared_at: String,
    pub source_id: String,
    // The field is mandatory. Only an explicit null denotes unavailable provenance.
    #[serde(deserialize_with = "Option::<String>::deserialize")]
    pub verification_ref: Option<String>,
    pub spy_sessions: Vec<SpySession>,
    pub traders: Vec<TraderSeriesInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkVerdict {
    ConditionalOfflineOutperformed,
    ConditionalOfflineUnderperformed,
    Ineligible,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraderBenchmarkReport {
    pub mandate: Mandate,
    pub trader_id: String,
    pub start_date: String,
    pub end_date: String,
    pub sample_count: usize,
    pub calendar_span_days: i64,
    pub min_sessions_required: usize,
    pub min_calendar_days_required: i64,
    pub spy_compounded_return_pct: f64,
    pub gross_compounded_return_pct: f64,
    pub net_compounded_return_pct: f64,
    pub stress_2x_compounded_return_pct: f64,
    pub net_excess_pct_pts: f64,
    pub stress_2x_excess_pct_pts: f64,
    pub spy_max_drawdown_pct: f64,
    pub net_max_drawdown_pct: f64,
    pub stress_2x_max_drawdown_pct: f64,
    pub net_drawdown_delta_pct_pts: f64,
    pub sum_daily_friction_bps: f64,
    pub avg_daily_friction_bps: f64,
    pub compounded_friction_drag_pct_pts: f64,
    pub stress_2x_friction_drag_pct_pts: f64,
    pub beats_spy_net_1x: bool,
    pub beats_spy_net_2x_stress: bool,
    pub respects_drawdown_guard: bool,
    pub eligible_offline: bool,
    pub ineligibility_reasons: Vec<String>,
    pub verdict: BenchmarkVerdict,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkReport {
    pub check_kind: String,
    pub auto_promotion_allowed: bool,
    pub benchmark_symbol: String,
    pub evaluation_mode: EvaluationMode,
    pub predeclared_at: String,
    pub source_id: String,
    pub verification_ref: Option<String>,
    pub both_system_traders_present: bool,
    pub all_traders_conditional_offline_outperformed: bool,
    pub disclaimer: String,
    pub traders: Vec<TraderBenchmarkReport>,
}

pub fn handle_benchmark(args: BenchmarkArgs) -> Result<()> {
    let raw = fs::read_to_string(&args.input)
        .with_context(|| format!("failed to read benchmark input {}", args.input.display()))?;
    let input: BenchmarkInput = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse benchmark JSON {}", args.input.display()))?;
    let report = evaluate_benchmark(&input)?;
    let today = chrono::Utc::now().date_naive();
    ensure!(
        parse_date(&report.traders[0].end_date, "end_date")? < today,
        "only completed past sessions may be compared"
    );
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", format_human_report(&report));
    }
    Ok(())
}

pub fn evaluate_benchmark(input: &BenchmarkInput) -> Result<BenchmarkReport> {
    let benchmark_symbol = canonicalize_symbol(&input.benchmark_symbol);
    ensure!(
        benchmark_symbol == DEFAULT_BENCHMARK_SYMBOL,
        "unsupported benchmark_symbol `{}`",
        input.benchmark_symbol
    );
    ensure!(
        input.benchmark_return_basis == BenchmarkReturnBasis::TotalReturn,
        "benchmark_return_basis must be `total_return`"
    );
    ensure!(
        !input.source_id.trim().is_empty(),
        "source_id must be non-empty"
    );
    let predeclared_at = parse_date(&input.predeclared_at, "predeclared_at")?;
    let spy_map = validate_spy_series(&input.spy_sessions)?;
    ensure!(
        !input.traders.is_empty(),
        "input must include at least one trader series"
    );

    let verification_ref = input
        .verification_ref
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let mut seen = BTreeSet::new();
    let mut traders = Vec::with_capacity(input.traders.len());
    for series in &input.traders {
        let mandate = resolve_mandate(&series.trader_id)?;
        ensure!(
            seen.insert(mandate),
            "duplicate trader `{mandate}` in input"
        );
        traders.push(evaluate_trader(
            mandate,
            &series.sessions,
            &spy_map,
            input.evaluation_mode,
            predeclared_at,
            verification_ref.is_some(),
        )?);
    }

    Ok(BenchmarkReport {
        check_kind: "conditional_offline_check".to_string(),
        auto_promotion_allowed: false,
        benchmark_symbol,
        evaluation_mode: input.evaluation_mode,
        predeclared_at: predeclared_at.format("%Y-%m-%d").to_string(),
        source_id: input.source_id.trim().to_string(),
        verification_ref,
        both_system_traders_present: seen.contains(&Mandate::ShortTerm)
            && seen.contains(&Mandate::LongTerm),
        all_traders_conditional_offline_outperformed: seen.len() == 2
            && traders
                .iter()
                .all(|t| t.verdict == BenchmarkVerdict::ConditionalOfflineOutperformed),
        disclaimer: BENCHMARK_DISCLAIMER.to_string(),
        traders,
    })
}

fn resolve_mandate(raw: &str) -> Result<Mandate> {
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "trader_id must not be empty");
    Mandate::from_slug(trimmed).with_context(|| format!("invalid trader_id `{raw}`"))
}

fn parse_date(raw: &str, ctx: &str) -> Result<NaiveDate> {
    let trimmed = raw.trim();
    ensure!(
        trimmed.len() == 10,
        "invalid date `{raw}` in {ctx}; expected YYYY-MM-DD"
    );
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .with_context(|| format!("invalid date `{raw}` in {ctx}; expected YYYY-MM-DD"))
}

fn parse_session_date(raw: &str, ctx: &str) -> Result<NaiveDate> {
    let date = parse_date(raw, ctx)?;
    ensure!(
        !matches!(date.weekday(), Weekday::Sat | Weekday::Sun),
        "weekend date `{date}` in {ctx}"
    );
    Ok(date)
}

fn validate_spy_series(sessions: &[SpySession]) -> Result<BTreeMap<NaiveDate, f64>> {
    ensure!(
        !sessions.is_empty(),
        "{DEFAULT_BENCHMARK_SYMBOL} series must not be empty"
    );
    let mut out = BTreeMap::new();
    let mut prev: Option<NaiveDate> = None;
    for p in sessions {
        let d = parse_session_date(&p.date, DEFAULT_BENCHMARK_SYMBOL)?;
        ensure!(
            !out.contains_key(&d),
            "duplicate date `{d}` in {DEFAULT_BENCHMARK_SYMBOL}"
        );
        if let Some(pr) = prev {
            ensure!(
                d > pr,
                "unsorted dates in {DEFAULT_BENCHMARK_SYMBOL}: `{d}` follows `{pr}`"
            );
            let gap = (d - pr).num_days();
            ensure!(
                gap <= MAX_SESSION_GAP_CALENDAR_DAYS,
                "excessive gap of {gap}d in {DEFAULT_BENCHMARK_SYMBOL} between `{pr}` and `{d}`"
            );
        }
        ensure!(
            p.total_return.is_finite()
                && (MIN_SPY_DAILY_RETURN..=MAX_SPY_DAILY_RETURN).contains(&p.total_return),
            "SPY total_return out of bounds on `{d}`: {}",
            p.total_return
        );
        out.insert(d, p.total_return);
        prev = Some(d);
    }
    Ok(out)
}

fn evaluate_trader(
    mandate: Mandate,
    sessions: &[TraderSession],
    spy_map: &BTreeMap<NaiveDate, f64>,
    mode: EvaluationMode,
    predeclared_at: NaiveDate,
    has_verification_ref: bool,
) -> Result<TraderBenchmarkReport> {
    let label = mandate.canonical_slug();
    ensure!(!sessions.is_empty(), "{label} series must not be empty");
    let mut dates = Vec::with_capacity(sessions.len());
    let mut seen = BTreeSet::new();
    let mut prev: Option<NaiveDate> = None;
    for s in sessions {
        let d = parse_session_date(&s.date, label)?;
        ensure!(seen.insert(d), "duplicate date `{d}` in {label}");
        if let Some(pr) = prev {
            ensure!(d > pr, "unsorted dates in {label}: `{d}` follows `{pr}`");
        }
        ensure!(
            spy_map.contains_key(&d),
            "misaligned date `{d}` in {label}: missing from frozen SPY window"
        );
        validate_trader_session(label, d, s)?;
        dates.push(d);
        prev = Some(d);
    }
    for &spy_d in spy_map.keys() {
        ensure!(
            seen.contains(&spy_d),
            "missing session date `{spy_d}` in {label}: must match exact frozen SPY window"
        );
    }

    let (mut spy_c, mut gross_c, mut net_c, mut s2x_c) =
        (Curve::new(), Curve::new(), Curve::new(), Curve::new());
    let mut sum_friction = 0.0_f64;
    for (&d, s) in dates.iter().zip(sessions.iter()) {
        spy_c.step(spy_map[&d], DEFAULT_BENCHMARK_SYMBOL, d)?;
        gross_c.step(s.gross_return, label, d)?;
        net_c.step(s.gross_return - s.friction_cost, label, d)?;
        s2x_c.step(s.gross_return - 2.0 * s.friction_cost, label, d)?;
        sum_friction += s.friction_cost;
        ensure!(
            sum_friction.is_finite(),
            "numerical overflow summing friction in {label}"
        );
    }

    let (start_date, end_date, sample_count) = (dates[0], dates[dates.len() - 1], sessions.len());
    let calendar_span_days = (end_date - start_date).num_days();
    let (min_sessions_required, min_calendar_days_required) = match mandate {
        Mandate::ShortTerm => (SHORT_TERM_MIN_SESSIONS, SHORT_TERM_MIN_CALENDAR_DAYS),
        Mandate::LongTerm => (LONG_TERM_MIN_SESSIONS, LONG_TERM_MIN_CALENDAR_DAYS),
    };
    let (spy_pct, gross_pct, net_pct, s2x_pct) = (
        spy_c.ret_pct(),
        gross_c.ret_pct(),
        net_c.ret_pct(),
        s2x_c.ret_pct(),
    );
    let (net_excess, s2x_excess) = (net_pct - spy_pct, s2x_pct - spy_pct);
    let (spy_dd, net_dd, s2x_dd) = (
        spy_c.max_dd * 100.0,
        net_c.max_dd * 100.0,
        s2x_c.max_dd * 100.0,
    );
    let sum_bps = sum_friction * 10_000.0;
    let avg_bps = sum_bps / (sample_count as f64);
    let (drag_1x, drag_2x) = (gross_pct - net_pct, gross_pct - s2x_pct);
    let all = [
        spy_pct, gross_pct, net_pct, s2x_pct, net_excess, s2x_excess, spy_dd, net_dd, s2x_dd,
        sum_bps, avg_bps, drag_1x, drag_2x,
    ];
    ensure!(
        all.iter().all(|v| v.is_finite()),
        "numerical overflow in metrics for {label}"
    );

    let mut reasons = Vec::new();
    if mode != EvaluationMode::PredeclaredOutOfSample {
        reasons.push("retrospective history cannot pass eligibility".to_string());
    }
    if !has_verification_ref {
        reasons.push("unverified history: missing non-empty verification_ref".to_string());
    }
    if start_date <= predeclared_at {
        reasons.push(format!(
            "first session `{start_date}` must be strictly after predeclared_at `{predeclared_at}`"
        ));
    }
    if sum_friction <= NET_RETURN_CONSISTENCY_TOL {
        reasons.push(
            "all-zero friction costs or costs below numerical precision cannot pass eligibility"
                .to_string(),
        );
    }
    if sample_count < min_sessions_required {
        reasons.push(format!(
            "insufficient sessions: {sample_count} < {min_sessions_required}"
        ));
    }
    if calendar_span_days < min_calendar_days_required {
        reasons.push(format!(
            "insufficient calendar span: {calendar_span_days}d < {min_calendar_days_required}d"
        ));
    }

    let eligible_offline = reasons.is_empty();
    // Floating point noise near a tie is not evidence of excess return.
    let tolerance_pp = NET_RETURN_CONSISTENCY_TOL * 100.0;
    let (beats_spy_net_1x, beats_spy_net_2x_stress) =
        (net_excess > tolerance_pp, s2x_excess > tolerance_pp);
    let dd_cap = spy_dd + MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS;
    let respects_drawdown_guard = net_dd < RUIN_DRAWDOWN_PCT
        && s2x_dd < RUIN_DRAWDOWN_PCT
        && net_dd <= dd_cap
        && s2x_dd <= dd_cap;
    let verdict = if !eligible_offline {
        BenchmarkVerdict::Ineligible
    } else if beats_spy_net_1x && beats_spy_net_2x_stress && respects_drawdown_guard {
        BenchmarkVerdict::ConditionalOfflineOutperformed
    } else {
        BenchmarkVerdict::ConditionalOfflineUnderperformed
    };

    Ok(TraderBenchmarkReport {
        mandate,
        trader_id: label.to_string(),
        start_date: start_date.format("%Y-%m-%d").to_string(),
        end_date: end_date.format("%Y-%m-%d").to_string(),
        sample_count,
        calendar_span_days,
        min_sessions_required,
        min_calendar_days_required,
        spy_compounded_return_pct: spy_pct,
        gross_compounded_return_pct: gross_pct,
        net_compounded_return_pct: net_pct,
        stress_2x_compounded_return_pct: s2x_pct,
        net_excess_pct_pts: net_excess,
        stress_2x_excess_pct_pts: s2x_excess,
        spy_max_drawdown_pct: spy_dd,
        net_max_drawdown_pct: net_dd,
        stress_2x_max_drawdown_pct: s2x_dd,
        net_drawdown_delta_pct_pts: net_dd - spy_dd,
        sum_daily_friction_bps: sum_bps,
        avg_daily_friction_bps: avg_bps,
        compounded_friction_drag_pct_pts: drag_1x,
        stress_2x_friction_drag_pct_pts: drag_2x,
        beats_spy_net_1x,
        beats_spy_net_2x_stress,
        respects_drawdown_guard,
        eligible_offline,
        ineligibility_reasons: reasons,
        verdict,
    })
}

fn validate_trader_session(label: &str, d: NaiveDate, s: &TraderSession) -> Result<()> {
    ensure!(
        s.gross_return.is_finite()
            && (MIN_GROSS_DAILY_RETURN..=MAX_GROSS_DAILY_RETURN).contains(&s.gross_return),
        "{label} gross_return out of bounds on `{d}`: {}",
        s.gross_return
    );
    ensure!(
        s.friction_cost.is_finite() && (0.0..=MAX_DAILY_FRICTION_COST).contains(&s.friction_cost),
        "{label} friction_cost out of bounds on `{d}`: {}",
        s.friction_cost
    );
    let (net_1x, net_2x) = (
        s.gross_return - s.friction_cost,
        s.gross_return - 2.0 * s.friction_cost,
    );
    ensure!(
        net_1x.is_finite() && net_1x > -1.0,
        "{label} net_1x <= -1.0 on `{d}`: {net_1x}"
    );
    ensure!(
        net_2x.is_finite() && net_2x > -1.0,
        "{label} net_2x_stress <= -1.0 on `{d}`: {net_2x}"
    );
    if let Some(rep) = s.reported_net_return {
        ensure!(
            rep.is_finite() && (rep - net_1x).abs() <= NET_RETURN_CONSISTENCY_TOL,
            "inconsistent reported_net_return in {label} on `{d}`: reported={rep}, expected={net_1x}"
        );
    }
    Ok(())
}

struct Curve {
    equity: f64,
    peak: f64,
    max_dd: f64,
}

impl Curve {
    fn new() -> Self {
        Self {
            equity: 1.0,
            peak: 1.0,
            max_dd: 0.0,
        }
    }
    fn step(&mut self, daily_ret: f64, series: &str, d: NaiveDate) -> Result<()> {
        let next = self.equity * (1.0 + daily_ret);
        if !next.is_finite() || next <= 0.0 {
            bail!("numerical overflow or non-positive equity in `{series}` on `{d}`");
        }
        self.equity = next;
        self.peak = self.peak.max(self.equity);
        let dd = (self.peak - self.equity) / self.peak;
        ensure!(
            dd.is_finite() && dd >= 0.0,
            "invalid drawdown in `{series}` on `{d}`"
        );
        self.max_dd = self.max_dd.max(dd);
        Ok(())
    }
    fn ret_pct(&self) -> f64 {
        (self.equity - 1.0) * 100.0
    }
}

fn format_excess_status(excess_pp: f64, beat: bool, tol_pp: f64) -> String {
    if excess_pp.abs() <= tol_pp {
        return format!("0.00 pp (tie within {tol_pp:.0e} pp tol, beat={beat})");
    }
    if excess_pp.abs() < 0.005 {
        return format!("{excess_pp:+.6} pp (beat={beat})");
    }
    format!("{excess_pp:+.2} pp (beat={beat})")
}

pub fn format_human_report(r: &BenchmarkReport) -> String {
    let tol_pp = NET_RETURN_CONSISTENCY_TOL * 100.0;
    let mut out = format!(
        "QuantVibe Conditional Offline Net-vs-{} Check ({})\n  mode={:?} | predeclared_at={} | source={} | verification_ref={} | auto_promotion={}\n  both_system_traders={} | all_conditional_outperformed={}\n",
        r.benchmark_symbol, r.check_kind, r.evaluation_mode, r.predeclared_at, r.source_id,
        r.verification_ref.as_deref().unwrap_or("<missing>"), r.auto_promotion_allowed,
        r.both_system_traders_present, r.all_traders_conditional_offline_outperformed
    );
    for t in &r.traders {
        let ex_1x = format_excess_status(t.net_excess_pct_pts, t.beats_spy_net_1x, tol_pp);
        let ex_2x = format_excess_status(
            t.stress_2x_excess_pct_pts,
            t.beats_spy_net_2x_stress,
            tol_pp,
        );
        out.push_str(&format!(
            "\n[{}] verdict={:?} | eligible_offline={} | dd_guard={}\n  window  : {}..{} ({} sessions / {}d; min {} / {}d)\n  returns : SPY={:+.2}% | gross={:+.2}% | net_1x={:+.2}% | net_2x={:+.2}%\n  excess  : net_1x={ex_1x} | net_2x={ex_2x}\n  drawdown: SPY={:.2}% | net_1x={:.2}% (delta {:+.2} pp) | net_2x={:.2}%\n  friction: sum={:.2} bps | avg={:.2} bps/d | drag_1x={:.2} pp | drag_2x={:.2} pp\n",
            t.trader_id, t.verdict, t.eligible_offline, t.respects_drawdown_guard,
            t.start_date, t.end_date, t.sample_count, t.calendar_span_days,
            t.min_sessions_required, t.min_calendar_days_required,
            t.spy_compounded_return_pct, t.gross_compounded_return_pct, t.net_compounded_return_pct,
            t.stress_2x_compounded_return_pct, t.spy_max_drawdown_pct,
            t.net_max_drawdown_pct, t.net_drawdown_delta_pct_pts, t.stress_2x_max_drawdown_pct,
            t.sum_daily_friction_bps, t.avg_daily_friction_bps, t.compounded_friction_drag_pct_pts,
            t.stress_2x_friction_drag_pct_pts
        ));
        if !t.ineligibility_reasons.is_empty() {
            out.push_str(&format!(
                "  reasons : {}\n",
                t.ineligibility_reasons.join("; ")
            ));
        }
    }
    out.push_str(&format!("\nNote: {}\n", r.disclaimer));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn sample_input(days: usize, friction_per_day: f64, extra_excess: f64) -> BenchmarkInput {
        let mut dates = Vec::with_capacity(days);
        let mut cur = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        while dates.len() < days {
            if !matches!(cur.weekday(), Weekday::Sat | Weekday::Sun) {
                dates.push(cur.format("%Y-%m-%d").to_string());
            }
            cur += Duration::days(1);
        }
        BenchmarkInput {
            benchmark_symbol: "SPY".to_string(),
            benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
            evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
            predeclared_at: "2025-01-01".to_string(),
            source_id: "unit-test".to_string(),
            verification_ref: Some("ref-1".to_string()),
            spy_sessions: dates
                .iter()
                .map(|d| SpySession {
                    date: d.clone(),
                    total_return: 0.001,
                })
                .collect(),
            traders: vec![TraderSeriesInput {
                trader_id: "system-short-term-alpha".to_string(),
                sessions: dates
                    .iter()
                    .map(|d| TraderSession {
                        date: d.clone(),
                        gross_return: 0.001 + 2.0 * friction_per_day + extra_excess,
                        friction_cost: friction_per_day,
                        reported_net_return: None,
                    })
                    .collect(),
            }],
        }
    }

    #[test]
    fn sum_friction_at_or_below_tolerance_is_ineligible_and_tiny_excess_is_reported_honestly() {
        assert_eq!(NET_RETURN_CONSISTENCY_TOL, 1e-9);
        // Exact boundary: sum_friction == 1e-9 (placed on a single day among 65).
        let mut at_tol = sample_input(65, 0.0, 0.001);
        at_tol.traders[0].sessions[0].friction_cost = 1e-9;
        let rep = evaluate_benchmark(&at_tol).unwrap();
        assert!(!rep.traders[0].eligible_offline);
        assert_eq!(rep.traders[0].verdict, BenchmarkVerdict::Ineligible);

        // Just above 1e-9 with real excess passes friction gate.
        let mut above_tol = sample_input(65, 0.0, 0.001);
        above_tol.traders[0].sessions[0].friction_cost = 2e-9;
        let rep_ok = evaluate_benchmark(&above_tol).unwrap();
        assert!(rep_ok.traders[0].eligible_offline);

        // Tiny excess within tie tolerance is not reported as outperformance or -0.00 pp.
        let tied = sample_input(65, 0.0001, 0.0);
        let rep_tied = evaluate_benchmark(&tied).unwrap();
        assert!(!rep_tied.traders[0].beats_spy_net_2x_stress);
        let text = format_human_report(&rep_tied);
        assert!(text.contains("tie within 1e-7 pp tol"), "got:\n{text}");
        assert!(!text.contains("-0.00 pp"), "got:\n{text}");

        // Small nonzero excess above tolerance prints 6 decimals instead of "+0.00 pp".
        let tiny_pos = format_excess_status(0.00025, true, 1e-7);
        assert_eq!(tiny_pos, "+0.000250 pp (beat=true)");
        let tiny_neg_tie = format_excess_status(-1e-9, false, 1e-7);
        assert!(tiny_neg_tie.starts_with("0.00 pp (tie within"));
    }
}
