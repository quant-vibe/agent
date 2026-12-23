//! Construction of immutable baselines from snapshot-backed observations and descriptive comparison.
use super::{
    baseline::{
        is_clean_text, is_non_zero_lower_hex, is_valid_id, validate_baseline, AcceptanceContract,
        BaselineSpec, DeskBaselineAudit, DeskBaselineMetrics, DeskHorizonContract,
        DeskTemplateBinding, IncumbentBinding, JointBaselineSpan, ObservedPaperBaseline,
        EMBARGO_SESSIONS, FAMILY_ALPHA, LONG_TERM_BLOCK_WIDTH, LONG_TERM_TEMPLATE_PATH,
        LONG_TERM_TEMPLATE_SLUG, MAX_BASELINE_BYTES, MAX_LOCKFILE_BYTES, MIN_BLOCKS,
        MIN_INDEPENDENT_REVIEWERS, MIN_REPRODUCTION_RECEIPTS, SHORT_TERM_BLOCK_WIDTH,
        SHORT_TERM_TEMPLATE_PATH, SHORT_TERM_TEMPLATE_SLUG, TESTS_PER_VARIANT,
    },
    observations::DESKS,
    sha,
    snapshot::{ensure_real_dir, parent_dir, read_regular_file},
};
use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use quant_agent::{
    benchmark::{
        LONG_TERM_MIN_CALENDAR_DAYS, LONG_TERM_MIN_SESSIONS, MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS,
        NET_RETURN_CONSISTENCY_TOL, RUIN_DRAWDOWN_PCT, SHORT_TERM_MIN_CALENDAR_DAYS,
        SHORT_TERM_MIN_SESSIONS,
    },
    config::DEFAULT_BENCHMARK_SYMBOL,
    templates::{get_bundled_template, parse_template_markdown},
};
use serde_json::{json, Value};
use std::{collections::BTreeSet, io::ErrorKind, path::Path};

pub struct BaselineBuildParams<'a> {
    pub baseline_id: &'a str,
    pub git_commit: &'a str,
    pub strategy_fingerprint: &'a str,
    pub short_term_ledger_id: &'a str,
    pub long_term_ledger_id: &'a str,
    pub repo_root: &'a Path,
}

struct IncumbentRepoFiles {
    cargo_lock_sha256: String,
    agent_config_example_sha256: String,
    short_version: String,
    short_sha256: String,
    long_version: String,
    long_sha256: String,
}

fn read_repo_template(
    real_root: &Path,
    rel_path: &str,
    expected_slug: &str,
) -> Result<(String, String)> {
    let bytes = read_regular_file(&real_root.join(rel_path), MAX_BASELINE_BYTES)?;
    let raw = std::str::from_utf8(&bytes)
        .with_context(|| format!("template {rel_path} is not valid UTF-8"))?;
    let parsed = parse_template_markdown(raw)
        .with_context(|| format!("failed to parse template frontmatter in {rel_path}"))?;
    ensure!(
        parsed.slug == expected_slug,
        "template {rel_path} slug mismatch: expected {expected_slug}, got {}",
        parsed.slug
    );
    ensure!(
        is_clean_text(&parsed.version),
        "template {rel_path} has empty or invalid version"
    );
    let bundled = get_bundled_template(expected_slug)
        .with_context(|| format!("missing compiled bundled template {expected_slug}"))?;
    ensure!(
        parsed.version == bundled.version && parsed.content_sha256 == bundled.content_sha256,
        "template {rel_path} on disk (version={}, sha={}) differs from compiled binary bundle (version={}, sha={}); rebuild benchmark_monitor from --repo-root before freezing a baseline",
        parsed.version,
        parsed.content_sha256,
        bundled.version,
        bundled.content_sha256
    );
    Ok((parsed.version, sha(&bytes)))
}

fn read_incumbent_repo_files(repo_root: &Path) -> Result<IncumbentRepoFiles> {
    let real_root = ensure_real_dir(repo_root, "--repo-root")?;
    let _ = ensure_real_dir(&real_root.join("templates"), "templates directory")?;
    let cargo_lock_sha256 = sha(&read_regular_file(
        &real_root.join("Cargo.lock"),
        MAX_LOCKFILE_BYTES,
    )?);
    let agent_config_example_sha256 = sha(&read_regular_file(
        &real_root.join("agent_config.example.txtpb"),
        MAX_BASELINE_BYTES,
    )?);
    let (short_version, short_sha256) = read_repo_template(
        &real_root,
        SHORT_TERM_TEMPLATE_PATH,
        SHORT_TERM_TEMPLATE_SLUG,
    )?;
    let (long_version, long_sha256) =
        read_repo_template(&real_root, LONG_TERM_TEMPLATE_PATH, LONG_TERM_TEMPLATE_SLUG)?;
    Ok(IncumbentRepoFiles {
        cargo_lock_sha256,
        agent_config_example_sha256,
        short_version,
        short_sha256,
        long_version,
        long_sha256,
    })
}

fn verify_ledger_bindings(
    real_root: &Path,
    short_id: &str,
    long_id: &str,
    strategy_fingerprint: &str,
) -> Result<()> {
    let docs_dir = ensure_real_dir(&real_root.join("docs"), "docs directory")?;
    let studies_dir = ensure_real_dir(&docs_dir.join("studies"), "docs/studies directory")?;
    let ledger_bytes = read_regular_file(&studies_dir.join("ledger.json"), MAX_BASELINE_BYTES)?;
    let rows: Vec<Value> = serde_json::from_slice(&ledger_bytes)
        .context("invalid JSON in docs/studies/ledger.json")?;
    for (id, mandate) in [(short_id, "short_term"), (long_id, "long_term")] {
        let row = rows
            .iter()
            .find(|r| r["id"].as_str() == Some(id))
            .with_context(|| {
                format!("ledger entry `{id}` not found in docs/studies/ledger.json")
            })?;
        ensure!(
            row["mandate"].as_str() == Some(mandate),
            "ledger entry `{id}` mandate mismatch: expected `{mandate}`"
        );
        ensure!(
            row["after_source"].as_str() == Some(strategy_fingerprint),
            "ledger entry `{id}` after_source does not match --strategy-fingerprint {strategy_fingerprint}"
        );
    }
    Ok(())
}

/// Validates --write-baseline CLI parameters, pinned repo files, ledger bindings, and destination
/// path upfront before any network fetch or snapshot processing.
pub fn validate_build_params(params: &BaselineBuildParams<'_>, dest: &Path) -> Result<()> {
    ensure!(
        is_valid_id(params.baseline_id),
        "invalid --baseline-id (expected lowercase alphanumeric and hyphens, <= 64 chars)"
    );
    ensure!(
        is_non_zero_lower_hex(params.git_commit, 40)
            || is_non_zero_lower_hex(params.git_commit, 64),
        "invalid --incumbent-commit (expected 40- or 64-character non-zero lowercase hex)"
    );
    ensure!(
        is_non_zero_lower_hex(params.strategy_fingerprint, 64),
        "invalid --strategy-fingerprint (expected 64-character non-zero lowercase hex)"
    );
    ensure!(
        is_valid_id(params.short_term_ledger_id)
            && is_valid_id(params.long_term_ledger_id)
            && params.short_term_ledger_id != params.long_term_ledger_id,
        "invalid or duplicate --short-term-ledger-id / --long-term-ledger-id"
    );
    let real_root = ensure_real_dir(params.repo_root, "--repo-root")?;
    let _ = read_incumbent_repo_files(&real_root)?;
    verify_ledger_bindings(
        &real_root,
        params.short_term_ledger_id,
        params.long_term_ledger_id,
        params.strategy_fingerprint,
    )?;
    ensure!(
        dest.file_name().is_some(),
        "--write-baseline path must include a filename: {}",
        dest.display()
    );
    let parent = parent_dir(dest)?;
    let _ = ensure_real_dir(parent, "--write-baseline parent directory")?;
    match dest.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Ok(_) => bail!(
            "refusing to overwrite existing baseline file: {}",
            dest.display()
        ),
        Err(e) => Err(e).with_context(|| format!("stat failed for {}", dest.display())),
    }
}

fn parse_desk_metrics(v: &Value, expected_desk: &str) -> Result<DeskBaselineMetrics> {
    let desk = v["desk"].as_str().context("missing desk")?.to_owned();
    ensure!(desk == expected_desk, "unexpected desk order");
    Ok(DeskBaselineMetrics {
        desk,
        return_pct: v["return_pct"].as_f64().context("missing return_pct")?,
        excess_over_spy_pct_pts: v["excess_over_spy_pct_pts"]
            .as_f64()
            .context("missing excess_over_spy_pct_pts")?,
        max_drawdown_pct: v["max_drawdown_pct"]
            .as_f64()
            .context("missing max_drawdown_pct")?,
        respects_drawdown_guard_descriptive: v["respects_drawdown_guard_descriptive"]
            .as_bool()
            .context("missing dd guard")?,
        winning_sessions_vs_spy: v["winning_sessions_vs_spy"]
            .as_u64()
            .context("missing winning_sessions_vs_spy")?,
        losing_sessions_vs_spy: v["losing_sessions_vs_spy"]
            .as_u64()
            .context("missing losing_sessions_vs_spy")?,
        tied_sessions_vs_spy: v["tied_sessions_vs_spy"]
            .as_u64()
            .context("missing tied_sessions_vs_spy")?,
        worst_session_excess_pct_pts: v["worst_session_excess_pct_pts"]
            .as_f64()
            .context("missing worst_session_excess_pct_pts")?,
        worst_session_date: v["worst_session_date"]
            .as_str()
            .context("missing worst_session_date")?
            .parse()?,
        best_session_excess_pct_pts: v["best_session_excess_pct_pts"]
            .as_f64()
            .context("missing best_session_excess_pct_pts")?,
        best_session_date: v["best_session_date"]
            .as_str()
            .context("missing best_session_date")?
            .parse()?,
        worst_5_session_excess_pct_pts: v["worst_5_session_excess_pct_pts"].as_f64(),
        worst_5_session_end_date: v["worst_5_session_end_date"]
            .as_str()
            .map(str::parse)
            .transpose()?,
    })
}

fn parse_desk_audit(q: &Value, gate: &Value, expected_desk: &str) -> Result<DeskBaselineAudit> {
    let desk = q["desk"]
        .as_str()
        .context("missing quality desk")?
        .to_owned();
    ensure!(desk == expected_desk, "unexpected quality desk order");
    ensure!(
        gate["desk"].as_str() == Some(expected_desk),
        "unexpected horizon gate desk order"
    );
    let run_versions: Vec<String> = q["recent_run_versions"]
        .as_array()
        .context("missing recent_run_versions")?
        .iter()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    Ok(DeskBaselineAudit {
        desk,
        independent_contiguous_intervals: usize::try_from(
            gate["observed_contiguous_intervals"]
                .as_u64()
                .context("missing observed_contiguous_intervals")?,
        )
        .context("observed_contiguous_intervals overflow")?,
        independent_calendar_span_days: gate["observed_calendar_span_days"]
            .as_i64()
            .context("missing observed_calendar_span_days")?,
        meets_minimum_sample: gate["meets_minimum_sample"]
            .as_bool()
            .context("missing meets_minimum_sample")?,
        profile_version: q["active_template_version"]
            .as_str()
            .context("missing active_template_version")?
            .to_owned(),
        recent_run_versions: run_versions,
        local_bundled_version: q["local_bundled_version"]
            .as_str()
            .context("missing local_bundled_version")?
            .to_owned(),
        accounting_inconsistent_snapshots: q["accounting_inconsistent_snapshots"]
            .as_u64()
            .context("missing accounting_inconsistent_snapshots")?,
        nonzero_cash_flow_snapshots: q["nonzero_cash_flow_snapshots"]
            .as_u64()
            .context("missing nonzero_cash_flow_snapshots")?,
        distinct_funded_capital_levels: q["distinct_funded_capital_levels"]
            .as_u64()
            .context("missing distinct_funded_capital_levels")?,
        non_verified_fills_in_sample: q["non_verified_fills_in_sample"]
            .as_u64()
            .context("missing non_verified_fills_in_sample")?,
        recent_fills_inspected: q["recent_fills_inspected"]
            .as_u64()
            .context("missing recent_fills_inspected")?,
        total_fills_count: q["total_fills_count"]
            .as_u64()
            .context("missing total_fills_count")?,
        benchmark_price_mismatches: q["benchmark_price_mismatches"]
            .as_u64()
            .context("missing benchmark_price_mismatches")?,
        benchmark_price_compared_marks: q["benchmark_price_compared_marks"]
            .as_u64()
            .context("missing benchmark_price_compared_marks")?,
    })
}

pub fn build_baseline_from_report(
    report: &Value,
    params: &BaselineBuildParams<'_>,
) -> Result<BaselineSpec> {
    let obs = &report["observations"];
    let manifest_sha = obs["inputs_manifest_sha256"]
        .as_str()
        .context("writing a baseline requires a frozen snapshot with inputs_manifest_sha256 (use --from-snapshot or --save-snapshot)")?
        .to_owned();
    let src_arr = obs["source_sha256"]
        .as_array()
        .context("missing source_sha256")?;
    ensure!(src_arr.len() == 3, "expected 3 source_sha256 entries");
    let source_sha256 = [
        src_arr[0]
            .as_str()
            .context("bad source_sha256[0]")?
            .to_owned(),
        src_arr[1]
            .as_str()
            .context("bad source_sha256[1]")?
            .to_owned(),
        src_arr[2]
            .as_str()
            .context("bad source_sha256[2]")?
            .to_owned(),
    ];

    let real_root = ensure_real_dir(params.repo_root, "--repo-root")?;
    let repo_files = read_incumbent_repo_files(&real_root)?;
    verify_ledger_bindings(
        &real_root,
        params.short_term_ledger_id,
        params.long_term_ledger_id,
        params.strategy_fingerprint,
    )?;

    let captured_at: DateTime<Utc> = obs["captured_at_utc"]
        .as_str()
        .context("missing captured_at_utc")?
        .parse()?;
    let spy_capture: DateTime<Utc> = obs["spy_capture"]
        .as_str()
        .context("missing spy_capture")?
        .parse()?;
    let as_of: NaiveDate = obs["as_of"].as_str().context("missing as_of")?.parse()?;
    let lc = &obs["longest_contiguous"];
    ensure!(
        lc.is_object(),
        "cannot freeze baseline without a longest_contiguous matched run"
    );
    let desks_arr = lc["desks"]
        .as_array()
        .context("missing longest_contiguous.desks")?;
    ensure!(desks_arr.len() == 2, "expected 2 desk summaries");
    let spy_ret_0 = desks_arr[0]["spy_return_pct"]
        .as_f64()
        .context("missing spy_return_pct")?;
    let spy_ret_1 = desks_arr[1]["spy_return_pct"]
        .as_f64()
        .context("missing spy_return_pct for long-term desk")?;
    let spy_dd_0 = desks_arr[0]["spy_max_drawdown_pct"]
        .as_f64()
        .context("missing spy_max_drawdown_pct")?;
    let spy_dd_1 = desks_arr[1]["spy_max_drawdown_pct"]
        .as_f64()
        .context("missing spy_max_drawdown_pct for long-term desk")?;
    ensure!(
        (spy_ret_0 - spy_ret_1).abs() <= 1e-12 && (spy_dd_0 - spy_dd_1).abs() <= 1e-12,
        "joint desk summaries disagree on SPY benchmark metrics"
    );
    let joint = JointBaselineSpan {
        anchor_session: lc["anchor_session"]
            .as_str()
            .context("missing anchor_session")?
            .parse()?,
        start_session: lc["start_session"]
            .as_str()
            .context("missing start_session")?
            .parse()?,
        end_session: lc["end_session"]
            .as_str()
            .context("missing end_session")?
            .parse()?,
        intervals: usize::try_from(lc["intervals"].as_u64().context("missing intervals")?)
            .context("intervals overflow")?,
        calendar_span_days: lc["calendar_span_days"]
            .as_i64()
            .context("missing calendar_span_days")?,
        spy_return_pct: spy_ret_0,
        spy_max_drawdown_pct: spy_dd_0,
        desks: [
            parse_desk_metrics(&desks_arr[0], DESKS[0])?,
            parse_desk_metrics(&desks_arr[1], DESKS[1])?,
        ],
    };

    let quality_arr = obs["quality"].as_array().context("missing quality")?;
    let gates_arr = obs["horizon_gates"]
        .as_array()
        .context("missing horizon_gates")?;
    ensure!(
        quality_arr.len() == 2 && gates_arr.len() == 2,
        "expected 2 desk audits"
    );
    let desks_audit = [
        parse_desk_audit(&quality_arr[0], &gates_arr[0], DESKS[0])?,
        parse_desk_audit(&quality_arr[1], &gates_arr[1], DESKS[1])?,
    ];
    let caveats: Vec<String> = obs["caveats"]
        .as_array()
        .context("missing caveats")?
        .iter()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let history_days_requested = u32::try_from(
        obs["history_days_requested"]
            .as_u64()
            .context("missing history_days_requested")?,
    )
    .context("history_days_requested out of u32 range")?;

    // Use the frozen snapshot's captured_at_utc for frozen_at_utc so offline regeneration
    // from the same snapshot is byte-for-byte deterministic.
    let spec = BaselineSpec {
        schema_version: 1,
        baseline_id: params.baseline_id.to_owned(),
        frozen_at_utc: captured_at,
        approval: "unproven".to_owned(),
        eligible_for_promotion: false,
        purpose: "Frozen incumbent baseline for paired out-of-sample improvement verification and descriptive paper drift tracking. Descriptive baseline observations are not causal proof.".to_owned(),
        incumbent: IncumbentBinding {
            git_commit: params.git_commit.to_owned(),
            strategy_fingerprint: params.strategy_fingerprint.to_owned(),
            short_term_ledger_id: params.short_term_ledger_id.to_owned(),
            long_term_ledger_id: params.long_term_ledger_id.to_owned(),
            cargo_lock_sha256: repo_files.cargo_lock_sha256,
            agent_config_example_sha256: repo_files.agent_config_example_sha256,
            desks: [
                DeskTemplateBinding {
                    desk: DESKS[0].to_owned(),
                    mandate: "short_term".to_owned(),
                    template_slug: SHORT_TERM_TEMPLATE_SLUG.to_owned(),
                    template_version: repo_files.short_version,
                    template_path: SHORT_TERM_TEMPLATE_PATH.to_owned(),
                    template_sha256: repo_files.short_sha256,
                },
                DeskTemplateBinding {
                    desk: DESKS[1].to_owned(),
                    mandate: "long_term".to_owned(),
                    template_slug: LONG_TERM_TEMPLATE_SLUG.to_owned(),
                    template_version: repo_files.long_version,
                    template_path: LONG_TERM_TEMPLATE_PATH.to_owned(),
                    template_sha256: repo_files.long_sha256,
                },
            ],
        },
        acceptance_contract: AcceptanceContract {
            benchmark_symbol: DEFAULT_BENCHMARK_SYMBOL.to_owned(),
            benchmark_return_basis: "total_return".to_owned(),
            friction_stress_multipliers: [1, 2],
            ruin_drawdown_pct_lt: RUIN_DRAWDOWN_PCT,
            max_drawdown_excess_over_spy_pct_pts: MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS,
            candidate_drawdown_no_worse_than_incumbent: true,
            tie_tolerance: NET_RETURN_CONSISTENCY_TOL,
            family_alpha: FAMILY_ALPHA,
            tests_per_variant: TESTS_PER_VARIANT,
            min_non_overlapping_blocks: MIN_BLOCKS,
            min_independent_reproduction_receipts: MIN_REPRODUCTION_RECEIPTS,
            min_independent_reviewers: MIN_INDEPENDENT_REVIEWERS,
            embargo_sessions: EMBARGO_SESSIONS,
            desks: [
                DeskHorizonContract {
                    desk: DESKS[0].to_owned(),
                    mandate: "short_term".to_owned(),
                    min_sessions: SHORT_TERM_MIN_SESSIONS,
                    min_calendar_days: SHORT_TERM_MIN_CALENDAR_DAYS,
                    block_width_sessions: SHORT_TERM_BLOCK_WIDTH,
                },
                DeskHorizonContract {
                    desk: DESKS[1].to_owned(),
                    mandate: "long_term".to_owned(),
                    min_sessions: LONG_TERM_MIN_SESSIONS,
                    min_calendar_days: LONG_TERM_MIN_CALENDAR_DAYS,
                    block_width_sessions: LONG_TERM_BLOCK_WIDTH,
                },
            ],
        },
        observed_paper_baseline: ObservedPaperBaseline {
            captured_at_utc: captured_at,
            as_of,
            spy_capture,
            source_origin: obs["source_origin"]
                .as_str()
                .context("missing source_origin")?
                .to_owned(),
            history_days_requested,
            status: report["status"].as_str().unwrap_or("unknown").to_owned(),
            latest_matched: obs["latest_matched"].as_bool().unwrap_or(false),
            joint_matched_intervals: usize::try_from(
                obs["matched_intervals"].as_u64().unwrap_or(0),
            )
            .context("matched_intervals overflow")?,
            inputs_manifest_sha256: manifest_sha,
            source_sha256,
            joint_longest_contiguous: joint,
            desks_audit,
            caveats,
        },
    };
    validate_baseline(&spec)?;
    Ok(spec)
}

fn find_desk<'a>(arr: Option<&'a Vec<Value>>, desk: &str) -> Option<&'a Value> {
    arr?.iter().find(|item| item["desk"].as_str() == Some(desk))
}

pub(crate) fn clean_delta(current: Option<f64>, baseline: f64) -> Option<f64> {
    let delta = current? - baseline;
    if !delta.is_finite() {
        return None;
    }
    // Snap sub-1e-12 pp IEEE-754 JSON decimal roundtrip ULP noise (e.g. -4.44e-16) to exact 0.0.
    Some(if delta.abs() <= 1e-12 { 0.0 } else { delta })
}

pub fn compare_against_baseline(
    obs: &Value,
    baseline: &BaselineSpec,
    baseline_sha256: &str,
) -> Result<Value> {
    let base_obs = &baseline.observed_paper_baseline;
    let base_joint = &base_obs.joint_longest_contiguous;
    let cur_joint = &obs["longest_contiguous"];
    let cur_desks = cur_joint["desks"].as_array();
    let cur_gates = obs["horizon_gates"].as_array();
    let cur_quality = obs["quality"].as_array();

    let cur_intervals = cur_joint["intervals"].as_u64();
    let same_joint_window = cur_joint["anchor_session"].as_str()
        == Some(base_joint.anchor_session.to_string().as_str())
        && cur_joint["start_session"].as_str()
            == Some(base_joint.start_session.to_string().as_str())
        && cur_joint["end_session"].as_str() == Some(base_joint.end_session.to_string().as_str())
        && cur_intervals == Some(base_joint.intervals as u64);
    let same_snapshot_inputs =
        obs["inputs_manifest_sha256"].as_str() == Some(base_obs.inputs_manifest_sha256.as_str());

    let cur_spy_ret = cur_desks
        .and_then(|arr| arr.first())
        .and_then(|m| m["spy_return_pct"].as_f64());
    let cur_spy_dd = cur_desks
        .and_then(|arr| arr.first())
        .and_then(|m| m["spy_max_drawdown_pct"].as_f64());
    let spy_ret_delta = clean_delta(cur_spy_ret, base_joint.spy_return_pct);
    let spy_dd_delta = clean_delta(cur_spy_dd, base_joint.spy_max_drawdown_pct);

    let mut any_run_version_changed = false;
    let mut any_nonzero_delta =
        spy_ret_delta.is_some_and(|d| d != 0.0) || spy_dd_delta.is_some_and(|d| d != 0.0);
    let mut desks_out = Vec::with_capacity(2);
    for (idx, desk_name) in DESKS.iter().enumerate() {
        let base_m = &base_joint.desks[idx];
        let base_a = &base_obs.desks_audit[idx];
        let cur_m = find_desk(cur_desks, desk_name);
        let cur_g = find_desk(cur_gates, desk_name);
        let cur_q = find_desk(cur_quality, desk_name);

        let cur_ret = cur_m.and_then(|m| m["return_pct"].as_f64());
        let cur_ex = cur_m.and_then(|m| m["excess_over_spy_pct_pts"].as_f64());
        let cur_dd = cur_m.and_then(|m| m["max_drawdown_pct"].as_f64());
        let ret_delta = clean_delta(cur_ret, base_m.return_pct);
        let ex_delta = clean_delta(cur_ex, base_m.excess_over_spy_pct_pts);
        let dd_delta = clean_delta(cur_dd, base_m.max_drawdown_pct);
        if [ret_delta, ex_delta, dd_delta]
            .into_iter()
            .flatten()
            .any(|d| d != 0.0)
        {
            any_nonzero_delta = true;
        }

        let cur_ind_intervals = cur_g
            .and_then(|g| g["observed_contiguous_intervals"].as_u64())
            .and_then(|v| i64::try_from(v).ok());
        let base_ind_i64 = i64::try_from(base_a.independent_contiguous_intervals).ok();
        let intervals_delta = cur_ind_intervals
            .zip(base_ind_i64)
            .and_then(|(c, b)| c.checked_sub(b));

        let cur_run_versions: BTreeSet<String> = cur_q
            .and_then(|q| q["recent_run_versions"].as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let base_run_versions: BTreeSet<String> =
            base_a.recent_run_versions.iter().cloned().collect();
        let run_versions_changed = cur_run_versions != base_run_versions;
        any_run_version_changed |= run_versions_changed;

        desks_out.push(json!({
            "desk": desk_name,
            "baseline_return_pct": base_m.return_pct,
            "current_return_pct": cur_ret,
            "return_delta_pp": ret_delta,
            "baseline_excess_over_spy_pct_pts": base_m.excess_over_spy_pct_pts,
            "current_excess_over_spy_pct_pts": cur_ex,
            "excess_vs_spy_delta_pp": ex_delta,
            "baseline_max_drawdown_pct": base_m.max_drawdown_pct,
            "current_max_drawdown_pct": cur_dd,
            "max_drawdown_delta_pp": dd_delta,
            "baseline_independent_intervals": base_a.independent_contiguous_intervals,
            "current_independent_intervals": cur_ind_intervals,
            "independent_intervals_delta": intervals_delta,
            "baseline_run_versions": base_a.recent_run_versions,
            "current_run_versions": cur_run_versions,
            "run_versions_changed": run_versions_changed,
        }));
    }

    let mut comparison_caveats = vec!["non_paired_descriptive_comparison_not_causal_proof"];
    if cur_desks.is_none() {
        comparison_caveats.push("no_current_longest_contiguous_run");
    } else if same_joint_window {
        comparison_caveats.push("identical_joint_window_no_new_joint_contiguous_sessions");
        if !same_snapshot_inputs && any_nonzero_delta {
            comparison_caveats.push("same_joint_window_values_restated_since_baseline");
        }
    } else {
        comparison_caveats.push("different_market_windows_not_directly_comparable");
    }
    if obs["as_of"]
        .as_str()
        .and_then(|s| s.parse::<NaiveDate>().ok())
        .is_some_and(|cur_as_of| cur_as_of < base_obs.as_of)
    {
        comparison_caveats.push("current_as_of_precedes_baseline");
    }
    if any_run_version_changed {
        comparison_caveats.push("run_template_versions_changed_since_baseline");
    }

    let base_win_label = format!(
        "anchor {}, {} -> {} ({} sessions)",
        base_joint.anchor_session,
        base_joint.start_session,
        base_joint.end_session,
        base_joint.intervals
    );
    let cur_win_label = match (
        cur_joint["anchor_session"].as_str(),
        cur_joint["start_session"].as_str(),
        cur_joint["end_session"].as_str(),
        cur_intervals,
    ) {
        (Some(a), Some(s), Some(e), Some(n)) => {
            Some(format!("anchor {a}, {s} -> {e} ({n} sessions)"))
        }
        _ => None,
    };

    Ok(json!({
        "baseline_id": baseline.baseline_id,
        "baseline_sha256": baseline_sha256,
        "incumbent_git_commit": baseline.incumbent.git_commit,
        "incumbent_strategy_fingerprint": baseline.incumbent.strategy_fingerprint,
        "baseline_frozen_at_utc": baseline.frozen_at_utc,
        "baseline_as_of": base_obs.as_of,
        "current_as_of": obs["as_of"],
        "baseline_joint_intervals": base_joint.intervals,
        "current_joint_intervals": cur_intervals,
        "baseline_joint_window": base_win_label,
        "current_joint_window": cur_win_label,
        "baseline_spy_return_pct": base_joint.spy_return_pct,
        "current_spy_return_pct": cur_spy_ret,
        "spy_return_delta_pp": spy_ret_delta,
        "same_joint_window": same_joint_window,
        "same_snapshot_inputs": same_snapshot_inputs,
        "is_paired_proof": false,
        "approval": "unproven",
        "eligible_for_promotion": false,
        "desks": desks_out,
        "comparison_caveats": comparison_caveats,
        "paired_proof_requirement": format!(
            "To prove improvement over incumbent {}, evaluate a same-date paired study with before_source={} via trader_evidence compare, supply two independent reproduction receipts, and complete five independent reviews.",
            baseline.baseline_id, baseline.incumbent.strategy_fingerprint
        ),
    }))
}
