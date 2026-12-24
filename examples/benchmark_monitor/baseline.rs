//! Immutable incumbent baseline schema, strict math/security validation, file I/O, and alignment checks.
//! A frozen baseline pins the incumbent strategy fingerprint, template/lockfile hashes,
//! canonical acceptance thresholds, and observed paper reference metrics so future candidates
//! can track descriptive drift and run paired out-of-sample improvement studies against it.
use super::{
    observations::{self, DESKS},
    sha,
    snapshot::{self, ensure_real_dir, read_regular_file},
    store_with_mode,
};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use quant_agent::{
    benchmark::{
        LONG_TERM_MIN_CALENDAR_DAYS, LONG_TERM_MIN_SESSIONS, MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS,
        NET_RETURN_CONSISTENCY_TOL, RUIN_DRAWDOWN_PCT, SHORT_TERM_MIN_CALENDAR_DAYS,
        SHORT_TERM_MIN_SESSIONS,
    },
    config::DEFAULT_BENCHMARK_SYMBOL,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) const MAX_BASELINE_BYTES: u64 = 1024 * 1024;
pub(crate) const MAX_LOCKFILE_BYTES: u64 = 8 * 1024 * 1024;
pub(crate) const FAMILY_ALPHA: f64 = 0.05;
pub(crate) const TESTS_PER_VARIANT: u32 = 8;
pub(crate) const MIN_BLOCKS: usize = 12;
pub(crate) const SHORT_TERM_BLOCK_WIDTH: usize = 5;
pub(crate) const LONG_TERM_BLOCK_WIDTH: usize = 21;
pub(crate) const MIN_REPRODUCTION_RECEIPTS: u32 = 2;
pub(crate) const MIN_INDEPENDENT_REVIEWERS: u32 = 5;
pub(crate) const EMBARGO_SESSIONS: u32 = 5;

pub(crate) const SHORT_TERM_TEMPLATE_SLUG: &str = "system-short-term-alpha";
pub(crate) const LONG_TERM_TEMPLATE_SLUG: &str = "system-long-term-player";
pub(crate) const SHORT_TERM_TEMPLATE_PATH: &str = "templates/system-short-term-alpha.md";
pub(crate) const LONG_TERM_TEMPLATE_PATH: &str = "templates/system-long-term-player.md";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeskTemplateBinding {
    pub desk: String,
    pub mandate: String,
    pub template_slug: String,
    pub template_version: String,
    pub template_path: String,
    pub template_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncumbentBinding {
    pub git_commit: String,
    pub strategy_fingerprint: String,
    pub short_term_ledger_id: String,
    pub long_term_ledger_id: String,
    pub cargo_lock_sha256: String,
    pub agent_config_example_sha256: String,
    pub desks: [DeskTemplateBinding; 2],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeskHorizonContract {
    pub desk: String,
    pub mandate: String,
    pub min_sessions: usize,
    pub min_calendar_days: i64,
    pub block_width_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceContract {
    pub benchmark_symbol: String,
    pub benchmark_return_basis: String,
    pub friction_stress_multipliers: [u8; 2],
    pub ruin_drawdown_pct_lt: f64,
    pub max_drawdown_excess_over_spy_pct_pts: f64,
    pub candidate_drawdown_no_worse_than_incumbent: bool,
    pub tie_tolerance: f64,
    pub family_alpha: f64,
    pub tests_per_variant: u32,
    pub min_non_overlapping_blocks: usize,
    pub min_independent_reproduction_receipts: u32,
    pub min_independent_reviewers: u32,
    pub embargo_sessions: u32,
    pub desks: [DeskHorizonContract; 2],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeskBaselineMetrics {
    pub desk: String,
    pub return_pct: f64,
    pub excess_over_spy_pct_pts: f64,
    pub max_drawdown_pct: f64,
    pub respects_drawdown_guard_descriptive: bool,
    pub winning_sessions_vs_spy: u64,
    pub losing_sessions_vs_spy: u64,
    pub tied_sessions_vs_spy: u64,
    pub worst_session_excess_pct_pts: f64,
    pub worst_session_date: NaiveDate,
    pub best_session_excess_pct_pts: f64,
    pub best_session_date: NaiveDate,
    pub worst_5_session_excess_pct_pts: Option<f64>,
    pub worst_5_session_end_date: Option<NaiveDate>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JointBaselineSpan {
    pub anchor_session: NaiveDate,
    pub start_session: NaiveDate,
    pub end_session: NaiveDate,
    pub intervals: usize,
    pub calendar_span_days: i64,
    pub spy_return_pct: f64,
    pub spy_max_drawdown_pct: f64,
    pub desks: [DeskBaselineMetrics; 2],
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeskBaselineAudit {
    pub desk: String,
    pub independent_contiguous_intervals: usize,
    pub independent_calendar_span_days: i64,
    pub meets_minimum_sample: bool,
    pub profile_version: String,
    pub recent_run_versions: Vec<String>,
    pub local_bundled_version: String,
    pub accounting_inconsistent_snapshots: u64,
    pub nonzero_cash_flow_snapshots: u64,
    pub distinct_funded_capital_levels: u64,
    pub non_verified_fills_in_sample: u64,
    pub recent_fills_inspected: u64,
    pub total_fills_count: u64,
    pub benchmark_price_mismatches: u64,
    pub benchmark_price_compared_marks: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservedPaperBaseline {
    pub captured_at_utc: DateTime<Utc>,
    pub as_of: NaiveDate,
    pub spy_capture: DateTime<Utc>,
    pub source_origin: String,
    pub history_days_requested: u32,
    pub status: String,
    pub latest_matched: bool,
    pub joint_matched_intervals: usize,
    pub inputs_manifest_sha256: String,
    pub source_sha256: [String; 3],
    pub joint_longest_contiguous: JointBaselineSpan,
    pub desks_audit: [DeskBaselineAudit; 2],
    pub caveats: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineSpec {
    pub schema_version: u32,
    pub baseline_id: String,
    pub frozen_at_utc: DateTime<Utc>,
    pub approval: String,
    pub eligible_for_promotion: bool,
    pub purpose: String,
    pub incumbent: IncumbentBinding,
    pub acceptance_contract: AcceptanceContract,
    pub observed_paper_baseline: ObservedPaperBaseline,
}

pub(crate) fn is_non_zero_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        && s.bytes().any(|b| b != b'0')
}

pub(crate) fn is_valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
        && !s.ends_with('-')
}

pub(crate) fn is_clean_text(s: &str) -> bool {
    !s.trim().is_empty() && !s.chars().any(char::is_control)
}

fn is_valid_non_neg_drawdown(v: f64) -> bool {
    v.is_finite() && !v.is_sign_negative() && (0.0..=100.0).contains(&v)
}

fn is_xnys_session(d: NaiveDate) -> bool {
    observations::sessions(d, d).len() == 1
}

fn validate_incumbent(inc: &IncumbentBinding) -> Result<()> {
    ensure!(
        is_non_zero_lower_hex(&inc.git_commit, 40) || is_non_zero_lower_hex(&inc.git_commit, 64),
        "invalid incumbent git_commit"
    );
    ensure!(
        is_non_zero_lower_hex(&inc.strategy_fingerprint, 64),
        "invalid incumbent strategy_fingerprint"
    );
    ensure!(
        is_valid_id(&inc.short_term_ledger_id)
            && is_valid_id(&inc.long_term_ledger_id)
            && inc.short_term_ledger_id != inc.long_term_ledger_id,
        "invalid or duplicate incumbent ledger IDs"
    );
    ensure!(
        is_non_zero_lower_hex(&inc.cargo_lock_sha256, 64)
            && is_non_zero_lower_hex(&inc.agent_config_example_sha256, 64),
        "invalid incumbent manifest SHA-256 digests"
    );
    let expected = [
        (
            DESKS[0],
            "short_term",
            SHORT_TERM_TEMPLATE_SLUG,
            SHORT_TERM_TEMPLATE_PATH,
        ),
        (
            DESKS[1],
            "long_term",
            LONG_TERM_TEMPLATE_SLUG,
            LONG_TERM_TEMPLATE_PATH,
        ),
    ];
    for (b, (desk, mandate, slug, path)) in inc.desks.iter().zip(expected) {
        ensure!(
            b.desk == desk
                && b.mandate == mandate
                && b.template_slug == slug
                && b.template_path == path
                && is_clean_text(&b.template_version)
                && is_non_zero_lower_hex(&b.template_sha256, 64),
            "invalid incumbent desk binding for {desk}"
        );
    }
    Ok(())
}

fn validate_contract(c: &AcceptanceContract) -> Result<()> {
    ensure!(
        c.benchmark_symbol == DEFAULT_BENCHMARK_SYMBOL
            && c.benchmark_return_basis == "total_return"
            && c.friction_stress_multipliers == [1, 2]
            && (c.ruin_drawdown_pct_lt - RUIN_DRAWDOWN_PCT).abs() <= 1e-12
            && (c.max_drawdown_excess_over_spy_pct_pts - MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS)
                .abs()
                <= 1e-12
            && c.candidate_drawdown_no_worse_than_incumbent
            && (c.tie_tolerance - NET_RETURN_CONSISTENCY_TOL).abs() <= 1e-15
            && (c.family_alpha - FAMILY_ALPHA).abs() <= 1e-12
            && c.tests_per_variant == TESTS_PER_VARIANT
            && c.min_non_overlapping_blocks == MIN_BLOCKS
            && c.min_independent_reproduction_receipts == MIN_REPRODUCTION_RECEIPTS
            && c.min_independent_reviewers == MIN_INDEPENDENT_REVIEWERS
            && c.embargo_sessions == EMBARGO_SESSIONS,
        "baseline acceptance_contract deviates from canonical protocol thresholds"
    );
    ensure!(
        c.desks[0].desk == DESKS[0]
            && c.desks[0].mandate == "short_term"
            && c.desks[0].min_sessions == SHORT_TERM_MIN_SESSIONS
            && c.desks[0].min_calendar_days == SHORT_TERM_MIN_CALENDAR_DAYS
            && c.desks[0].block_width_sessions == SHORT_TERM_BLOCK_WIDTH
            && c.desks[1].desk == DESKS[1]
            && c.desks[1].mandate == "long_term"
            && c.desks[1].min_sessions == LONG_TERM_MIN_SESSIONS
            && c.desks[1].min_calendar_days == LONG_TERM_MIN_CALENDAR_DAYS
            && c.desks[1].block_width_sessions == LONG_TERM_BLOCK_WIDTH,
        "baseline horizon thresholds deviate from canonical mandate minimums"
    );
    Ok(())
}

fn validate_desk_metrics(idx: usize, d: &DeskBaselineMetrics, j: &JointBaselineSpan) -> Result<()> {
    let expected_guard = d.max_drawdown_pct < RUIN_DRAWDOWN_PCT
        && d.max_drawdown_pct <= j.spy_max_drawdown_pct + MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS;
    let total_sessions = d
        .winning_sessions_vs_spy
        .checked_add(d.losing_sessions_vs_spy)
        .and_then(|s| s.checked_add(d.tied_sessions_vs_spy));
    let intervals_u64 = u64::try_from(j.intervals).ok();
    let tol_pp = NET_RETURN_CONSISTENCY_TOL * 100.0;
    let losing_sign_ok = if d.losing_sessions_vs_spy > 0 {
        d.worst_session_excess_pct_pts < -tol_pp
    } else {
        d.worst_session_excess_pct_pts >= -tol_pp - 1e-12
    };
    let winning_sign_ok = if d.winning_sessions_vs_spy > 0 {
        d.best_session_excess_pct_pts > tol_pp
    } else {
        d.best_session_excess_pct_pts <= tol_pp + 1e-12
    };
    let single_session_ok = j.intervals != 1
        || (d.worst_session_date == j.start_session
            && d.best_session_date == j.start_session
            && (d.worst_session_excess_pct_pts - d.best_session_excess_pct_pts).abs() <= 1e-12
            && (d.worst_session_excess_pct_pts - d.excess_over_spy_pct_pts).abs() <= 1e-6);
    let five_ok = if j.intervals >= 5 {
        d.worst_5_session_excess_pct_pts.is_some_and(f64::is_finite)
            && d.worst_5_session_end_date.is_some_and(|dt| {
                dt >= j.start_session
                    && dt <= j.end_session
                    && is_xnys_session(dt)
                    && observations::sessions(j.start_session, dt).len() >= 5
            })
    } else {
        d.worst_5_session_excess_pct_pts.is_none() && d.worst_5_session_end_date.is_none()
    };

    ensure!(
        d.desk == DESKS[idx]
            && d.return_pct.is_finite()
            && d.return_pct > -100.0
            && d.excess_over_spy_pct_pts.is_finite()
            && (d.excess_over_spy_pct_pts - (d.return_pct - j.spy_return_pct)).abs() <= 1e-6
            && is_valid_non_neg_drawdown(d.max_drawdown_pct)
            && d.max_drawdown_pct + 1e-9 >= (-d.return_pct).max(0.0)
            && d.respects_drawdown_guard_descriptive == expected_guard
            && total_sessions.is_some()
            && total_sessions == intervals_u64
            && d.worst_session_excess_pct_pts.is_finite()
            && d.best_session_excess_pct_pts.is_finite()
            && d.worst_session_excess_pct_pts <= d.best_session_excess_pct_pts + 1e-12
            && losing_sign_ok
            && winning_sign_ok
            && single_session_ok
            && d.worst_session_date >= j.start_session
            && d.worst_session_date <= j.end_session
            && is_xnys_session(d.worst_session_date)
            && d.best_session_date >= j.start_session
            && d.best_session_date <= j.end_session
            && is_xnys_session(d.best_session_date)
            && five_ok,
        "invalid baseline desk metrics for {}",
        DESKS[idx]
    );
    Ok(())
}

fn validate_observed(
    obs: &ObservedPaperBaseline,
    inc: &IncumbentBinding,
    contract: &AcceptanceContract,
    frozen_at: DateTime<Utc>,
    min_plausible: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<()> {
    ensure!(
        obs.captured_at_utc >= min_plausible
            && obs.captured_at_utc <= now
            && obs.captured_at_utc <= frozen_at
            && obs.spy_capture >= min_plausible
            && obs.spy_capture <= obs.captured_at_utc,
        "invalid baseline observation timestamps"
    );
    let min_date = min_plausible.date_naive();
    ensure!(
        obs.as_of >= min_date
            && is_xnys_session(obs.as_of)
            && observations::close(obs.as_of) <= obs.captured_at_utc,
        "invalid or future baseline as_of session date"
    );
    let validated_origin = snapshot::validate_api_base_url(Some(&obs.source_origin))
        .context("invalid source_origin in baseline")?;
    ensure!(
        obs.source_origin == validated_origin.origin,
        "non-canonical source_origin in baseline"
    );
    snapshot::validate_history_days(obs.history_days_requested)?;
    let expected_status = if obs.latest_matched {
        "observed"
    } else {
        "coverage_gap"
    };
    ensure!(
        obs.status == expected_status,
        "baseline observation status mismatches latest_matched"
    );
    ensure!(
        obs.joint_matched_intervals > 0,
        "baseline must record at least one matched interval"
    );
    ensure!(
        is_non_zero_lower_hex(&obs.inputs_manifest_sha256, 64)
            && obs
                .source_sha256
                .iter()
                .all(|h| is_non_zero_lower_hex(h, 64))
            && obs
                .source_sha256
                .iter()
                .all(|h| h != &obs.inputs_manifest_sha256)
            && obs.source_sha256[0] != obs.source_sha256[1]
            && obs.source_sha256[0] != obs.source_sha256[2]
            && obs.source_sha256[1] != obs.source_sha256[2],
        "invalid or duplicate baseline snapshot SHA-256 digests"
    );

    let j = &obs.joint_longest_contiguous;
    ensure!(
        j.intervals > 0
            && j.intervals <= obs.joint_matched_intervals
            && j.anchor_session >= min_date
            && j.anchor_session < j.start_session
            && j.start_session <= j.end_session
            && j.end_session <= obs.as_of
            && is_xnys_session(j.anchor_session)
            && is_xnys_session(j.start_session)
            && is_xnys_session(j.end_session)
            && observations::sessions(j.start_session, j.end_session).len() == j.intervals
            && j.intervals.checked_add(1)
                == Some(observations::sessions(j.anchor_session, j.end_session).len())
            && j.calendar_span_days == (j.end_session - j.start_session).num_days()
            && j.spy_return_pct.is_finite()
            && j.spy_return_pct > -100.0
            && is_valid_non_neg_drawdown(j.spy_max_drawdown_pct)
            && j.spy_max_drawdown_pct + 1e-9 >= (-j.spy_return_pct).max(0.0),
        "invalid baseline joint span"
    );
    for (idx, d) in j.desks.iter().enumerate() {
        validate_desk_metrics(idx, d, j)?;
    }

    for (idx, a) in obs.desks_audit.iter().enumerate() {
        let h = &contract.desks[idx];
        let expected_min = a.independent_contiguous_intervals >= h.min_sessions
            && a.independent_calendar_span_days >= h.min_calendar_days;
        let min_span_days =
            i64::try_from(a.independent_contiguous_intervals.saturating_sub(1)).unwrap_or(i64::MAX);
        ensure!(
            a.desk == DESKS[idx]
                && a.independent_contiguous_intervals >= j.intervals
                && a.independent_calendar_span_days >= min_span_days
                && a.meets_minimum_sample == expected_min
                && is_clean_text(&a.profile_version)
                && is_clean_text(&a.local_bundled_version)
                && a.local_bundled_version == inc.desks[idx].template_version
                && a.recent_run_versions.iter().all(|v| is_clean_text(v))
                && a.distinct_funded_capital_levels >= 1
                && a.non_verified_fills_in_sample <= a.recent_fills_inspected
                && a.recent_fills_inspected <= a.total_fills_count
                && a.benchmark_price_mismatches <= a.benchmark_price_compared_marks,
            "invalid baseline audit for {}",
            DESKS[idx]
        );
    }

    ensure!(
        obs.caveats.iter().all(|c| is_clean_text(c)),
        "baseline caveats contain empty or control characters"
    );
    let has_caveat = |name: &str| obs.caveats.iter().any(|c| c == name);
    ensure!(
        has_caveat("descriptive_paper_telemetry_only_not_paired_oos_proof")
            && has_caveat("observed_nav_no_2x_friction_stress_or_incumbent_arm"),
        "baseline caveats missing mandatory descriptive disclaimer"
    );
    if !obs.latest_matched {
        ensure!(
            has_caveat("latest_session_unmatched"),
            "baseline caveats missing latest_session_unmatched"
        );
    }
    if !obs.desks_audit[0].meets_minimum_sample {
        ensure!(
            has_caveat("short_term_below_minimum_horizon_sample"),
            "baseline caveats missing short_term_below_minimum_horizon_sample"
        );
    }
    if !obs.desks_audit[1].meets_minimum_sample {
        ensure!(
            has_caveat("long_term_below_minimum_horizon_sample"),
            "baseline caveats missing long_term_below_minimum_horizon_sample"
        );
    }
    if obs
        .desks_audit
        .iter()
        .any(|a| a.accounting_inconsistent_snapshots > 0)
    {
        ensure!(
            has_caveat("accounting_inconsistent_snapshots_present"),
            "baseline caveats missing accounting_inconsistent_snapshots_present"
        );
    }
    if obs
        .desks_audit
        .iter()
        .any(|a| a.non_verified_fills_in_sample > 0)
    {
        ensure!(
            has_caveat("unverified_or_flagged_fills_present"),
            "baseline caveats missing unverified_or_flagged_fills_present"
        );
    }
    if obs
        .desks_audit
        .iter()
        .any(|a| a.benchmark_price_mismatches > 0)
    {
        ensure!(
            has_caveat("benchmark_price_mismatch_detected"),
            "baseline caveats missing benchmark_price_mismatch_detected"
        );
    }
    Ok(())
}

pub fn validate_baseline(spec: &BaselineSpec) -> Result<()> {
    ensure!(
        spec.schema_version == 1,
        "unsupported baseline schema_version"
    );
    ensure!(is_valid_id(&spec.baseline_id), "invalid baseline_id");
    ensure!(
        spec.approval == "unproven",
        "baseline approval must remain 'unproven'"
    );
    ensure!(
        !spec.eligible_for_promotion,
        "baseline eligible_for_promotion must remain false"
    );
    ensure!(
        is_clean_text(&spec.purpose),
        "baseline purpose is empty or invalid"
    );

    let min_plausible = Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).single().unwrap();
    let now = Utc::now();
    ensure!(
        spec.frozen_at_utc >= min_plausible && spec.frozen_at_utc <= now,
        "baseline frozen_at_utc is out of bounds or in the future"
    );

    validate_incumbent(&spec.incumbent)?;
    validate_contract(&spec.acceptance_contract)?;
    validate_observed(
        &spec.observed_paper_baseline,
        &spec.incumbent,
        &spec.acceptance_contract,
        spec.frozen_at_utc,
        min_plausible,
        now,
    )
}

pub fn load_baseline(path: &Path) -> Result<(BaselineSpec, String)> {
    let bytes = read_regular_file(path, MAX_BASELINE_BYTES)?;
    let spec: BaselineSpec = serde_json::from_slice(&bytes)
        .with_context(|| format!("invalid baseline JSON: {}", path.display()))?;
    validate_baseline(&spec)?;
    Ok((spec, sha(&bytes)))
}

pub fn write_baseline(path: &Path, spec: &BaselineSpec) -> Result<String> {
    validate_baseline(spec)?;
    let mut data = serde_json::to_vec_pretty(spec)?;
    data.push(b'\n');
    store_with_mode(path, &data, false, Some(0o644))?;
    Ok(sha(&data))
}

pub fn verify_baseline_file(path: &Path, repo_root: Option<&Path>) -> Result<Value> {
    let (spec, file_sha) = load_baseline(path)?;
    let repo_alignment = if let Some(root) = repo_root {
        let real_root = ensure_real_dir(root, "--repo-root")?;
        let _ = ensure_real_dir(&real_root.join("templates"), "templates directory")?;
        let lock_bytes = read_regular_file(&real_root.join("Cargo.lock"), MAX_LOCKFILE_BYTES)?;
        let cfg_bytes = read_regular_file(
            &real_root.join("agent_config.example.txtpb"),
            MAX_BASELINE_BYTES,
        )?;
        let short_bytes = read_regular_file(
            &real_root.join(&spec.incumbent.desks[0].template_path),
            MAX_BASELINE_BYTES,
        )?;
        let long_bytes = read_regular_file(
            &real_root.join(&spec.incumbent.desks[1].template_path),
            MAX_BASELINE_BYTES,
        )?;
        let lock_match = sha(&lock_bytes) == spec.incumbent.cargo_lock_sha256;
        let cfg_match = sha(&cfg_bytes) == spec.incumbent.agent_config_example_sha256;
        let short_match = sha(&short_bytes) == spec.incumbent.desks[0].template_sha256;
        let long_match = sha(&long_bytes) == spec.incumbent.desks[1].template_sha256;
        let all_match = lock_match && cfg_match && short_match && long_match;
        let (matches_strategy_fp, current_strategy_fp, fp_status) =
            match super::fingerprint::inspect_repo_root_fingerprint(&real_root) {
                super::fingerprint::RepoFingerprintOutcome::Computed(fp) => {
                    let matched = fp == spec.incumbent.strategy_fingerprint;
                    (
                        Value::Bool(matched),
                        Value::String(fp),
                        if matched { "matched" } else { "diverged" },
                    )
                }
                super::fingerprint::RepoFingerprintOutcome::DirtyWorktree => (
                    Value::Bool(false),
                    Value::Null,
                    "dirty_worktree_unstaged_or_untracked",
                ),
                super::fingerprint::RepoFingerprintOutcome::Unavailable => {
                    (Value::Null, Value::Null, "unavailable")
                }
            };
        json!({
            "status": if all_match {
                "matches_incumbent_pinned_files"
            } else {
                "candidate_diverged_from_baseline_files"
            },
            "cargo_lock_matches": lock_match,
            "agent_config_example_matches": cfg_match,
            "short_term_template_matches": short_match,
            "long_term_template_matches": long_match,
            "matches_strategy_fingerprint": matches_strategy_fp,
            "current_strategy_fingerprint": current_strategy_fp,
            "strategy_fingerprint_status": fp_status,
        })
    } else {
        Value::Null
    };

    Ok(json!({
        "status": "valid_baseline",
        "baseline_id": spec.baseline_id,
        "baseline_sha256": file_sha,
        "frozen_at_utc": spec.frozen_at_utc,
        "approval": spec.approval,
        "eligible_for_promotion": spec.eligible_for_promotion,
        "incumbent_git_commit": spec.incumbent.git_commit,
        "incumbent_strategy_fingerprint": spec.incumbent.strategy_fingerprint,
        "inputs_manifest_sha256": spec.observed_paper_baseline.inputs_manifest_sha256,
        "observed_as_of": spec.observed_paper_baseline.as_of,
        "observed_joint_intervals": spec.observed_paper_baseline.joint_longest_contiguous.intervals,
        "repo_alignment": repo_alignment,
    }))
}
