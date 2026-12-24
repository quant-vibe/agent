use super::*;
use crate::{baseline, baseline_ops, observations, report, snapshot};
use std::path::{Path, PathBuf};

pub(crate) fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

pub(crate) fn copy_pinned_repo_files(dst: &Path) {
    let src = repo_root();
    fs::create_dir_all(dst.join("templates")).unwrap();
    fs::create_dir_all(dst.join("docs/studies")).unwrap();
    for rel in [
        "Cargo.lock",
        "agent_config.example.txtpb",
        "templates/system-short-term-alpha.md",
        "templates/system-long-term-player.md",
        "docs/studies/ledger.json",
    ] {
        fs::copy(src.join(rel), dst.join(rel)).unwrap();
    }
}

pub(crate) fn make_sample_snapshot(
    snap_dir: &Path,
    days: &[NaiveDate],
    short_navs: &[f64],
    long_navs: &[f64],
    spy_closes: &[f64],
    captured_at: chrono::DateTime<Utc>,
    short_run_ver: &str,
) {
    let spy_bytes = make_spy_doc(
        days,
        spy_closes,
        "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        captured_at - Duration::minutes(1),
    );
    let short_bytes = make_agent_doc(
        "short-term-alpha",
        "paper",
        "1.3.0",
        &[short_run_ver],
        days,
        short_navs,
        spy_closes,
        false,
        None,
    );
    let long_bytes = make_agent_doc(
        "long-term-player",
        "paper",
        "1.0.0",
        &["1.1.0"],
        days,
        long_navs,
        spy_closes,
        false,
        None,
    );
    let bundle = snapshot::RawBundle {
        desks: [short_bytes, long_bytes],
        spy: spy_bytes,
        now: captured_at,
        captured_history_days: 0,
        effective_history_days: 0,
        source_mode: "live",
        source_origin: quant_agent::config::DEFAULT_API_BASE_URL.to_owned(),
        is_default_origin: true,
        manifest_sha256: None,
    };
    snapshot::save_snapshot(snap_dir, &observations::DESKS, &bundle).unwrap();
}

pub(crate) fn valid_params(repo: &Path) -> baseline_ops::BaselineBuildParams<'_> {
    baseline_ops::BaselineBuildParams {
        baseline_id: "baseline-test-2026-12-23",
        git_commit: "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        strategy_fingerprint: "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        short_term_ledger_id: "tactical-008",
        long_term_ledger_id: "ownership-008",
        repo_root: repo,
    }
}

#[test]
fn committed_baseline_2026_12_23_is_valid_with_and_without_repo_alignment() {
    let root = repo_root();
    let baseline_path = root.join("docs/studies/baselines/baseline-2026-12-23.json");

    let no_repo = baseline::verify_baseline_file(&baseline_path, None).unwrap();
    assert_eq!(no_repo["status"], "valid_baseline");
    assert!(no_repo["repo_alignment"].is_null());

    let summary = baseline::verify_baseline_file(&baseline_path, Some(&root)).unwrap();
    assert_eq!(summary["status"], "valid_baseline");
    assert_eq!(summary["baseline_id"], "baseline-2026-12-23");
    assert_eq!(summary["approval"], "unproven");
    assert_eq!(summary["eligible_for_promotion"], false);
    assert_eq!(
        summary["incumbent_git_commit"],
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22"
    );
    assert_eq!(
        summary["incumbent_strategy_fingerprint"],
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01"
    );
    assert_eq!(summary["observed_as_of"], "2026-12-22");
    assert_eq!(summary["observed_joint_intervals"], 8);
    let align = &summary["repo_alignment"];
    let lock_ok = align["cargo_lock_matches"].as_bool().unwrap();
    let cfg_ok = align["agent_config_example_matches"].as_bool().unwrap();
    let short_ok = align["short_term_template_matches"].as_bool().unwrap();
    let long_ok = align["long_term_template_matches"].as_bool().unwrap();
    let expected_status = if lock_ok && cfg_ok && short_ok && long_ok {
        "matches_incumbent_pinned_files"
    } else {
        "candidate_diverged_from_baseline_files"
    };
    assert_eq!(align["status"], expected_status);
}

#[test]
fn build_write_verify_detects_divergence_noclobber_and_symlink_bypass_attempts() {
    let tmp = tempfile::tempdir().unwrap();
    let temp_repo = tmp.path().join("repo");
    copy_pinned_repo_files(&temp_repo);

    let days = vec![
        NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 3).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 4).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 5).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 6).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 9).unwrap(),
    ];
    let short_navs = vec![
        100_000.0, 101_000.0, 99_500.0, 102_000.0, 101_500.0, 103_000.0,
    ];
    let long_navs = vec![
        100_000.0, 100_500.0, 100_200.0, 101_100.0, 101_400.0, 102_200.0,
    ];
    let spy_closes = vec![500.0, 502.5, 499.0, 504.0, 503.0, 507.5];
    let captured_at = fixed_utc(2026, 3, 10, 2, 0, 0);

    let snap_dir = tmp.path().join("snap1");
    make_sample_snapshot(
        &snap_dir,
        &days,
        &short_navs,
        &long_navs,
        &spy_closes,
        captured_at,
        "1.6.0",
    );

    let obs = observations::collect_from_snapshot(&snap_dir, None).unwrap();
    let report_val = build_standalone_report(obs, "offline_snapshot");
    let params = valid_params(&temp_repo);
    let out1 = tmp.path().join("baseline-1.json");
    let out2 = tmp.path().join("baseline-2.json");

    baseline_ops::validate_build_params(&params, &out1).unwrap();
    let spec1 = baseline_ops::build_baseline_from_report(&report_val, &params).unwrap();
    let sha1 = baseline::write_baseline(&out1, &spec1).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&out1).unwrap().permissions().mode() & 0o777,
            0o644
        );
    }

    // Byte-for-byte deterministic regeneration from the same frozen snapshot.
    let spec2 = baseline_ops::build_baseline_from_report(&report_val, &params).unwrap();
    let sha2 = baseline::write_baseline(&out2, &spec2).unwrap();
    assert_eq!(sha1, sha2);
    assert_eq!(fs::read(&out1).unwrap(), fs::read(&out2).unwrap());

    // Refuse overwriting an existing baseline file (noclobber).
    let noclobber_err = baseline::write_baseline(&out1, &spec1).unwrap_err();
    let noclobber_msg = format!("{noclobber_err:#}").to_lowercase();
    assert!(
        noclobber_msg.contains("exists") || noclobber_msg.contains("persist"),
        "unexpected noclobber err: {noclobber_msg}"
    );
    let dup_err = baseline_ops::validate_build_params(&params, &out1).unwrap_err();
    assert!(
        dup_err.to_string().contains("refusing to overwrite"),
        "unexpected: {dup_err}"
    );

    // Alignment matches on untouched repo copy.
    let verified = baseline::verify_baseline_file(&out1, Some(&temp_repo)).unwrap();
    assert_eq!(
        verified["repo_alignment"]["status"],
        "matches_incumbent_pinned_files"
    );
    assert_eq!(verified["repo_alignment"]["cargo_lock_matches"], true);
    assert_eq!(
        verified["repo_alignment"]["agent_config_example_matches"],
        true
    );
    assert_eq!(
        verified["repo_alignment"]["short_term_template_matches"],
        true
    );
    assert_eq!(
        verified["repo_alignment"]["long_term_template_matches"],
        true
    );

    // Modifying a template and Cargo.lock flags candidate divergence while keeping baseline valid.
    let short_tpl = temp_repo.join("templates/system-short-term-alpha.md");
    let mut tpl_body = fs::read_to_string(&short_tpl).unwrap();
    tpl_body.push_str("\n<!-- candidate tweak -->\n");
    fs::write(&short_tpl, tpl_body).unwrap();
    let diverged = baseline::verify_baseline_file(&out1, Some(&temp_repo)).unwrap();
    assert_eq!(diverged["status"], "valid_baseline");
    assert_eq!(
        diverged["repo_alignment"]["status"],
        "candidate_diverged_from_baseline_files"
    );
    assert_eq!(
        diverged["repo_alignment"]["short_term_template_matches"],
        false
    );
    assert_eq!(
        diverged["repo_alignment"]["long_term_template_matches"],
        true
    );

    fs::write(temp_repo.join("Cargo.lock"), b"# modified lockfile\n").unwrap();
    let lock_div = baseline::verify_baseline_file(&out1, Some(&temp_repo)).unwrap();
    assert_eq!(lock_div["repo_alignment"]["cargo_lock_matches"], false);

    // Symlink guards on Unix: symlinked --repo-root (bare, trailing /, trailing /.),
    // symlinked templates/ directory, and symlinked pinned file all fail closed.
    #[cfg(unix)]
    {
        let sym_repo = tmp.path().join("repo-link");
        std::os::unix::fs::symlink(&temp_repo, &sym_repo).unwrap();
        for variant in [
            sym_repo.clone(),
            PathBuf::from(format!("{}/", sym_repo.display())),
            PathBuf::from(format!("{}/.", sym_repo.display())),
            PathBuf::from(format!("{}/./", sym_repo.display())),
        ] {
            let err = baseline::verify_baseline_file(&out1, Some(&variant)).unwrap_err();
            assert!(
                err.to_string().contains("not a real directory"),
                "variant {} unexpected err: {err}",
                variant.display()
            );
        }

        // Symlinked templates/ directory inside --repo-root fails closed.
        let sym_tpl_repo = tmp.path().join("repo-sym-tpl");
        copy_pinned_repo_files(&sym_tpl_repo);
        let real_tpl = tmp.path().join("external-templates");
        fs::rename(sym_tpl_repo.join("templates"), &real_tpl).unwrap();
        std::os::unix::fs::symlink(&real_tpl, sym_tpl_repo.join("templates")).unwrap();
        let err = baseline::verify_baseline_file(&out1, Some(&sym_tpl_repo)).unwrap_err();
        assert!(
            err.to_string()
                .contains("templates directory is not a real directory"),
            "unexpected: {err}"
        );

        // Symlinked Cargo.lock inside --repo-root fails closed.
        let ext_lock = tmp.path().join("ext.lock");
        fs::copy(temp_repo.join("Cargo.lock"), &ext_lock).unwrap();
        fs::remove_file(temp_repo.join("Cargo.lock")).unwrap();
        std::os::unix::fs::symlink(&ext_lock, temp_repo.join("Cargo.lock")).unwrap();
        let err = baseline::verify_baseline_file(&out1, Some(&temp_repo)).unwrap_err();
        assert!(
            err.to_string().contains("refusing symlink"),
            "unexpected: {err}"
        );
    }

    // Missing pinned repo file fails closed (never silently reports diverged).
    fs::remove_file(temp_repo.join("Cargo.lock")).unwrap();
    let miss_err = baseline::verify_baseline_file(&out1, Some(&temp_repo)).unwrap_err();
    assert!(
        miss_err.to_string().contains("missing file"),
        "unexpected: {miss_err}"
    );

    // Missing inputs_manifest_sha256 or longest_contiguous=null rejected by build_baseline_from_report.
    let clean_repo = tmp.path().join("repo-clean");
    copy_pinned_repo_files(&clean_repo);
    let clean_params = valid_params(&clean_repo);
    let mut no_manifest = report_val.clone();
    no_manifest["observations"]
        .as_object_mut()
        .unwrap()
        .remove("inputs_manifest_sha256");
    let err = baseline_ops::build_baseline_from_report(&no_manifest, &clean_params).unwrap_err();
    assert!(
        err.to_string().contains("inputs_manifest_sha256"),
        "unexpected: {err}"
    );

    let mut no_lc = report_val.clone();
    no_lc["observations"]["longest_contiguous"] = Value::Null;
    let err = baseline_ops::build_baseline_from_report(&no_lc, &clean_params).unwrap_err();
    assert!(
        err.to_string().contains("longest_contiguous"),
        "unexpected: {err}"
    );
}

#[test]
fn baseline_validation_rejects_symlinks_overflows_math_contradictions_and_tampering() {
    let tmp = tempfile::tempdir().unwrap();
    let base_path = repo_root().join("docs/studies/baselines/baseline-2026-12-23.json");
    let base_val: Value = serde_json::from_slice(&fs::read(&base_path).unwrap()).unwrap();

    let assert_rejected = |name: &str, mutated: Value, expected_substr: &str| {
        let p = tmp.path().join(format!("{name}.json"));
        fs::write(&p, serde_json::to_vec_pretty(&mutated).unwrap()).unwrap();
        let err = baseline::load_baseline(&p).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(expected_substr),
            "case `{name}` expected `{expected_substr}`, got `{msg}`"
        );
    };

    // Schema, unknown fields, approval, promotion, control chars
    let mut v = base_val.clone();
    v["rogue_field"] = json!(true);
    assert_rejected("unknown_field", v, "unknown field");

    let mut v = base_val.clone();
    v["schema_version"] = json!(2);
    assert_rejected("schema_ver", v, "schema_version");

    let mut v = base_val.clone();
    v["approval"] = json!("approved");
    assert_rejected("approval", v, "unproven");

    let mut v = base_val.clone();
    v["eligible_for_promotion"] = json!(true);
    assert_rejected("promo", v, "eligible_for_promotion");

    let mut v = base_val.clone();
    v["purpose"] = json!("line1\nline2");
    assert_rejected("purpose_ctrl", v, "purpose");

    // Timestamp & date bounds
    let mut v = base_val.clone();
    v["frozen_at_utc"] = json!((Utc::now() + Duration::days(3)).to_rfc3339());
    assert_rejected("future_frozen", v, "future");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["captured_at_utc"] = json!("2026-12-23T02:50:04Z");
    assert_rejected("captured_after_frozen", v, "observation timestamps");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["as_of"] = json!("2099-12-31");
    assert_rejected("future_as_of", v, "as_of");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["as_of"] = json!("2026-12-20"); // Sunday
    assert_rejected("weekend_as_of", v, "as_of");

    // Origin & digests
    let mut v = base_val.clone();
    v["observed_paper_baseline"]["source_origin"] =
        json!(format!("{}/", quant_agent::config::DEFAULT_API_BASE_URL));
    assert_rejected("non_canonical_origin", v, "non-canonical source_origin");

    let mut v = base_val.clone();
    v["incumbent"]["strategy_fingerprint"] = json!("0".repeat(64));
    assert_rejected("all_zero_fp", v, "strategy_fingerprint");

    let mut v = base_val.clone();
    v["incumbent"]["strategy_fingerprint"] =
        json!("698382D30C264C6D6EF5A342F206FF9A0297F78F531D468622F76E31A6A88F01");
    assert_rejected("upper_fp", v, "strategy_fingerprint");

    let mut v = base_val.clone();
    v["incumbent"]["desks"][0]["template_path"] = json!("../etc/passwd");
    assert_rejected("path_traversal_tpl", v, "incumbent desk binding");

    let mut v = base_val.clone();
    v["incumbent"]["long_term_ledger_id"] = v["incumbent"]["short_term_ledger_id"].clone();
    assert_rejected(
        "dup_ledger_ids",
        v,
        "invalid or duplicate incumbent ledger IDs",
    );

    let mut v = base_val.clone();
    let first = v["observed_paper_baseline"]["source_sha256"][0].clone();
    v["observed_paper_baseline"]["source_sha256"][1] = first;
    assert_rejected("dup_source_sha", v, "invalid or duplicate");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["inputs_manifest_sha256"] =
        v["observed_paper_baseline"]["source_sha256"][0].clone();
    assert_rejected("manifest_equals_src", v, "invalid or duplicate");

    // Acceptance contract tampering
    let mut v = base_val.clone();
    v["acceptance_contract"]["ruin_drawdown_pct_lt"] = json!(60.0);
    assert_rejected("weak_ruin_dd", v, "canonical protocol thresholds");

    let mut v = base_val.clone();
    v["acceptance_contract"]["friction_stress_multipliers"] = json!([1, 1]);
    assert_rejected("weak_friction", v, "canonical protocol thresholds");

    let mut v = base_val.clone();
    v["acceptance_contract"]["min_independent_reviewers"] = json!(3);
    assert_rejected("weak_reviewers", v, "canonical protocol thresholds");

    let mut v = base_val.clone();
    v["acceptance_contract"]["desks"][0]["min_sessions"] = json!(30);
    assert_rejected("weak_horizon", v, "canonical mandate minimums");

    // Arithmetic overflow & mathematical cross-field contradictions
    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["winning_sessions_vs_spy"] = json!(u64::MAX);
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["losing_sessions_vs_spy"] = json!(9u64);
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]["tied_sessions_vs_spy"] =
        json!(0u64);
    assert_rejected("u64_overflow_wlt", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]["return_pct"] =
        json!(-60.0);
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["excess_over_spy_pct_pts"] = json!(
        -60.0
            - v["observed_paper_baseline"]["joint_longest_contiguous"]["spy_return_pct"]
                .as_f64()
                .unwrap()
    );
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]["max_drawdown_pct"] =
        json!(4.0);
    assert_rejected("impossible_ret_vs_dd", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["winning_sessions_vs_spy"] = json!(8);
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["losing_sessions_vs_spy"] = json!(0);
    assert_rejected("wlt_sign_contradiction", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["worst_5_session_end_date"] = json!("2026-12-09");
    assert_rejected("worst5_too_early", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["worst_5_session_excess_pct_pts"] = Value::Null;
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["worst_5_session_end_date"] = Value::Null;
    assert_rejected("missing_worst5_ge5", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["intervals"] = json!(7);
    assert_rejected("xnys_interval_mismatch", v, "invalid baseline joint span");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_matched_intervals"] = json!(usize::MAX);
    v["observed_paper_baseline"]["joint_longest_contiguous"]["intervals"] = json!(usize::MAX);
    assert_rejected(
        "usize_max_intervals_overflow",
        v,
        "invalid baseline joint span",
    );

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["status"] = json!("observed");
    assert_rejected("status_mismatch", v, "mismatches latest_matched");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["excess_over_spy_pct_pts"] = json!(10.0);
    assert_rejected("bad_excess", v, "invalid baseline desk metrics");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["joint_longest_contiguous"]["desks"][0]
        ["respects_drawdown_guard_descriptive"] = json!(false);
    assert_rejected("bad_dd_guard", v, "invalid baseline desk metrics");

    // desks_audit invariants
    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["meets_minimum_sample"] = json!(true);
    assert_rejected("audit_min_sample_lie", v, "invalid baseline audit");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["independent_contiguous_intervals"] = json!(5);
    assert_rejected("audit_indep_lt_joint", v, "invalid baseline audit");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["distinct_funded_capital_levels"] = json!(0);
    assert_rejected("audit_zero_capital_lvl", v, "invalid baseline audit");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["local_bundled_version"] = json!("1.5.0");
    assert_rejected("audit_bundle_mismatch", v, "invalid baseline audit");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["non_verified_fills_in_sample"] = json!(999);
    assert_rejected("audit_fills_gt_inspected", v, "invalid baseline audit");

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["desks_audit"][0]["benchmark_price_mismatches"] = json!(99);
    assert_rejected("audit_spy_mismatch_gt_cmp", v, "invalid baseline audit");

    // Mandatory and conditional caveats
    let mut v = base_val.clone();
    v["observed_paper_baseline"]["caveats"] = json!(["coverage_gap_in_window"]);
    assert_rejected(
        "missing_mandatory_caveat",
        v,
        "mandatory descriptive disclaimer",
    );

    let mut v = base_val.clone();
    v["observed_paper_baseline"]["caveats"] = json!([
        "descriptive_paper_telemetry_only_not_paired_oos_proof",
        "observed_nav_no_2x_friction_stress_or_incumbent_arm"
    ]);
    assert_rejected(
        "missing_latest_unmatched_caveat",
        v,
        "latest_session_unmatched",
    );

    // Symlink baseline file refused
    #[cfg(unix)]
    {
        let sym = tmp.path().join("sym-baseline.json");
        std::os::unix::fs::symlink(&base_path, &sym).unwrap();
        let err = baseline::load_baseline(&sym).unwrap_err();
        assert!(
            err.to_string().contains("refusing symlink"),
            "unexpected: {err}"
        );
    }
}

#[test]
fn clean_delta_negative_zero_formatting_and_comparison_matrix() {
    // 1. Explicit clean_delta ULP noise snapping & boundary checks.
    let snapped_neg = baseline_ops::clean_delta(Some(1.0 - 4.44e-16), 1.0).unwrap();
    assert_eq!(snapped_neg, 0.0);
    assert!(!snapped_neg.is_sign_negative());
    assert_eq!(
        baseline_ops::clean_delta(Some(1.0 + 5e-13), 1.0).unwrap(),
        0.0
    );
    let preserved = baseline_ops::clean_delta(Some(1.0 - 2e-12), 1.0).unwrap();
    assert!((preserved + 2e-12).abs() < 1e-15);
    assert!(baseline_ops::clean_delta(Some(f64::NAN), 1.0).is_none());
    assert!(baseline_ops::clean_delta(Some(f64::INFINITY), 1.0).is_none());

    // 2. Build a real 3-session (< 5) baseline too to verify worst_5 == None passes validation.
    let tmp = tempfile::tempdir().unwrap();
    let temp_repo = tmp.path().join("repo");
    copy_pinned_repo_files(&temp_repo);

    let short_days = vec![
        NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 3).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 4).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 5).unwrap(),
    ];
    let short_snap = tmp.path().join("snap-3");
    make_sample_snapshot(
        &short_snap,
        &short_days,
        &[100_000.0, 100_500.0, 100_200.0, 101_000.0],
        &[100_000.0, 100_200.0, 100_100.0, 100_600.0],
        &[500.0, 501.0, 500.5, 502.0],
        fixed_utc(2026, 3, 6, 2, 0, 0),
        "1.6.0",
    );
    let obs_3 = observations::collect_from_snapshot(&short_snap, None).unwrap();
    let rep_3 = build_standalone_report(obs_3, "offline_snapshot");
    let spec_3 =
        baseline_ops::build_baseline_from_report(&rep_3, &valid_params(&temp_repo)).unwrap();
    assert!(spec_3
        .observed_paper_baseline
        .joint_longest_contiguous
        .desks[0]
        .worst_5_session_excess_pct_pts
        .is_none());

    // 3. Full 5-interval baseline & comparison matrix.
    let days1 = vec![
        NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 3).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 4).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 5).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 6).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 9).unwrap(),
    ];
    let snap1 = tmp.path().join("snap1");
    make_sample_snapshot(
        &snap1,
        &days1,
        &[
            100_000.0, 102_000.0, 99_000.0, 101_000.0, 100_500.0, 102_000.0,
        ],
        &[
            100_000.0, 100_500.0, 100_200.0, 101_000.0, 101_200.0, 101_500.0,
        ],
        &[500.0, 502.0, 500.0, 503.0, 502.5, 505.0],
        fixed_utc(2026, 3, 10, 2, 0, 0),
        "1.6.0",
    );
    let obs1 = observations::collect_from_snapshot(&snap1, None).unwrap();
    let rep1 = build_standalone_report(obs1.clone(), "offline_snapshot");
    let spec = baseline_ops::build_baseline_from_report(&rep1, &valid_params(&temp_repo)).unwrap();
    let base_file = tmp.path().join("base.json");
    let base_sha = baseline::write_baseline(&base_file, &spec).unwrap();
    let (loaded_spec, loaded_sha) = baseline::load_baseline(&base_file).unwrap();
    assert_eq!(base_sha, loaded_sha);

    // Self-comparison: exact 0.0 deltas and self-comparison caveats.
    let cmp_self =
        baseline_ops::compare_against_baseline(&obs1, &loaded_spec, &loaded_sha).unwrap();
    assert_eq!(cmp_self["same_joint_window"], true);
    assert_eq!(cmp_self["same_snapshot_inputs"], true);
    assert_eq!(cmp_self["is_paired_proof"], false);
    assert_eq!(cmp_self["approval"], "unproven");
    assert_eq!(cmp_self["eligible_for_promotion"], false);
    let self_caveats: Vec<&str> = cmp_self["comparison_caveats"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(self_caveats.contains(&"non_paired_descriptive_comparison_not_causal_proof"));
    assert!(self_caveats.contains(&"identical_joint_window_no_new_joint_contiguous_sessions"));
    for d in cmp_self["desks"].as_array().unwrap() {
        assert_eq!(d["return_delta_pp"].as_f64().unwrap(), 0.0);
        assert_eq!(d["excess_vs_spy_delta_pp"].as_f64().unwrap(), 0.0);
        assert_eq!(d["max_drawdown_delta_pp"].as_f64().unwrap(), 0.0);
        assert_eq!(d["independent_intervals_delta"].as_i64().unwrap(), 0);
        assert_eq!(d["run_versions_changed"], false);
    }

    // Same window but restated SPY/NAV values from a newer snapshot triggers restatement caveat.
    let snap_restated = tmp.path().join("snap-restated");
    make_sample_snapshot(
        &snap_restated,
        &days1,
        &[
            100_000.0, 102_000.0, 99_000.0, 101_000.0, 100_500.0, 102_100.0,
        ],
        &[
            100_000.0, 100_500.0, 100_200.0, 101_000.0, 101_200.0, 101_500.0,
        ],
        &[500.0, 502.0, 500.0, 503.0, 502.5, 505.5],
        fixed_utc(2026, 3, 10, 3, 0, 0),
        "1.6.0",
    );
    let obs_restated = observations::collect_from_snapshot(&snap_restated, None).unwrap();
    let cmp_restated =
        baseline_ops::compare_against_baseline(&obs_restated, &loaded_spec, &loaded_sha).unwrap();
    assert_eq!(cmp_restated["same_joint_window"], true);
    assert_eq!(cmp_restated["same_snapshot_inputs"], false);
    assert!(cmp_restated["comparison_caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "same_joint_window_values_restated_since_baseline"));

    // Newer shifted window with deeper max drawdown (102k -> 96k = 5.88% vs 2.94%),
    // higher final return (+5% vs +2%), extra session, and run version bump ("1.7.0").
    let mut days2 = days1.clone();
    days2.push(NaiveDate::from_ymd_opt(2026, 3, 10).unwrap());
    let snap2 = tmp.path().join("snap2");
    make_sample_snapshot(
        &snap2,
        &days2,
        &[
            100_000.0, 102_000.0, 96_000.0, 101_000.0, 100_500.0, 102_000.0, 105_000.0,
        ],
        &[
            100_000.0, 100_500.0, 100_200.0, 101_000.0, 101_200.0, 101_500.0, 102_000.0,
        ],
        &[500.0, 502.0, 500.0, 503.0, 502.5, 505.0, 505.0],
        fixed_utc(2026, 3, 11, 2, 0, 0),
        "1.7.0",
    );
    let obs2 = observations::collect_from_snapshot(&snap2, None).unwrap();
    let cmp_drift =
        baseline_ops::compare_against_baseline(&obs2, &loaded_spec, &loaded_sha).unwrap();
    let short_cmp = &cmp_drift["desks"][0];
    assert!((short_cmp["return_delta_pp"].as_f64().unwrap() - 3.0).abs() < 1e-9);
    assert!((short_cmp["excess_vs_spy_delta_pp"].as_f64().unwrap() - 3.0).abs() < 1e-9);
    let dd_delta = short_cmp["max_drawdown_delta_pp"].as_f64().unwrap();
    assert!((dd_delta - ((1.0 - 96.0 / 102.0) - (1.0 - 99.0 / 102.0)) * 100.0).abs() < 1e-9);
    assert_eq!(
        short_cmp["independent_intervals_delta"].as_i64().unwrap(),
        1
    );
    assert_eq!(short_cmp["run_versions_changed"], true);

    // Render Markdown & verify exact columns, numbers, negative-zero guard, and cell sanitization.
    let mut rep2 = build_standalone_report(obs2, "offline_snapshot");
    let mut cmp_for_md = cmp_drift;
    cmp_for_md["baseline_id"] = json!("base|evil`id\nnext");
    cmp_for_md["desks"][1]["return_delta_pp"] = json!(-0.004);
    cmp_for_md["desks"][1]["excess_vs_spy_delta_pp"] = json!(-1e-11);
    cmp_for_md["desks"][1]["max_drawdown_delta_pp"] = json!(-0.0);
    rep2["baseline_comparison"] = cmp_for_md;
    let md = report::render_text(&rep2);
    assert!(md.contains("## Comparison Against Frozen Baseline (`base evil id next`)"));
    assert!(md.contains("| Desk | Joint Return -> Current (Δ pp) | Joint Excess vs SPY -> Current (Δ pp) | Joint Max DD -> Current (Δ pp) | Indep. Sessions (Δ) | Run Versions Changed |"));
    assert!(md.contains("+2.00% -> +5.00% (+3.00 pp)"));
    assert!(md.contains("Joint SPY return:"));
    assert!(md.contains("five independent reviews"));
    assert!(!md.contains("-0.00%"), "found -0.00% in markdown:\n{md}");
    assert!(
        !md.contains("-0.00 pp"),
        "found -0.00 pp in markdown:\n{md}"
    );

    // Missing longest_contiguous & older as_of render cleanly as n/a with explicit caveats.
    let mut older_empty = obs1;
    older_empty["as_of"] = json!("2026-03-01");
    older_empty["longest_contiguous"] = Value::Null;
    let cmp_empty =
        baseline_ops::compare_against_baseline(&older_empty, &loaded_spec, &loaded_sha).unwrap();
    let empty_caveats: Vec<&str> = cmp_empty["comparison_caveats"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(empty_caveats.contains(&"no_current_longest_contiguous_run"));
    assert!(empty_caveats.contains(&"current_as_of_precedes_baseline"));
    let mut rep_empty = build_standalone_report(older_empty, "offline_snapshot");
    rep_empty["baseline_comparison"] = cmp_empty;
    let md_empty = report::render_text(&rep_empty);
    assert!(md_empty.contains("-> n/a (n/a)"));
}

#[test]
fn verify_baseline_reports_strategy_fingerprint_and_rejects_ietf_ipv6_2001_23() {
    use std::net::{IpAddr, Ipv6Addr};
    use std::process::Command;

    // 2001::/23 (2001:0000:: - 2001:01ff:ffff:...) is disallowed; 2001:200::1 is outside it.
    assert!(snapshot::is_disallowed_remote_ip(IpAddr::V6(
        "2001::1".parse::<Ipv6Addr>().unwrap()
    )));
    assert!(snapshot::is_disallowed_remote_ip(IpAddr::V6(
        "2001:1ff:ffff:ffff::1".parse::<Ipv6Addr>().unwrap()
    )));
    assert!(!snapshot::is_disallowed_remote_ip(IpAddr::V6(
        "2001:200::1".parse::<Ipv6Addr>().unwrap()
    )));
    assert!(snapshot::validate_api_base_url(Some("https://[2001:db8::1]")).is_err());
    assert!(snapshot::validate_api_base_url(Some("https://[2001:1::1]")).is_err());

    let tmp = tempfile::tempdir().unwrap();
    let git_repo = tmp.path().join("git-repo");
    copy_pinned_repo_files(&git_repo);
    fs::create_dir_all(git_repo.join("src")).unwrap();
    fs::create_dir_all(git_repo.join("proto")).unwrap();
    fs::write(git_repo.join("Cargo.toml"), b"[package]\nname = \"t\"\n").unwrap();
    fs::write(git_repo.join("src/lib.rs"), b"pub fn x() -> u32 { 1 }\n").unwrap();
    fs::write(git_repo.join("proto/README"), b"proto\n").unwrap();

    let run_git = |args: &[&str]| {
        let out = Command::new("git")
            .arg("-C")
            .arg(&git_repo)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["init", "-q"]);
    run_git(&["config", "user.name", "QuantVibe Test"]);
    run_git(&["config", "user.email", "test@example.com"]);
    run_git(&["add", "-A"]);
    run_git(&["commit", "-q", "-m", "init"]);

    let initial_fp = crate::fingerprint::strategy_fingerprint_in(&git_repo, None).unwrap();

    // Update temp repo ledger and build a baseline bound to initial_fp.
    let ledger_path = git_repo.join("docs/studies/ledger.json");
    let mut rows: Value = serde_json::from_slice(&fs::read(&ledger_path).unwrap()).unwrap();
    for row in rows.as_array_mut().unwrap() {
        if matches!(row["id"].as_str(), Some("tactical-008" | "ownership-008")) {
            row["after_source"] = json!(initial_fp);
        }
    }
    fs::write(&ledger_path, serde_json::to_vec_pretty(&rows).unwrap()).unwrap();

    let days = vec![
        NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 3).unwrap(),
    ];
    let snap = tmp.path().join("snap");
    make_sample_snapshot(
        &snap,
        &days,
        &[100_000.0, 100_500.0],
        &[100_000.0, 100_200.0],
        &[500.0, 501.0],
        fixed_utc(2026, 3, 4, 2, 0, 0),
        "1.6.0",
    );
    let obs = observations::collect_from_snapshot(&snap, None).unwrap();
    let rep = build_standalone_report(obs, "offline_snapshot");
    let params = baseline_ops::BaselineBuildParams {
        baseline_id: "baseline-git-fp-test",
        git_commit: "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        strategy_fingerprint: &initial_fp,
        short_term_ledger_id: "tactical-008",
        long_term_ledger_id: "ownership-008",
        repo_root: &git_repo,
    };
    let spec = baseline_ops::build_baseline_from_report(&rep, &params).unwrap();
    let base_file = tmp.path().join("base.json");
    baseline::write_baseline(&base_file, &spec).unwrap();

    // Clean match (even though docs/studies/ledger.json was edited, it is outside SOURCES).
    let matched = baseline::verify_baseline_file(&base_file, Some(&git_repo)).unwrap();
    assert_eq!(matched["status"], "valid_baseline");
    assert_eq!(matched["repo_alignment"]["matches_strategy_fingerprint"], true);
    assert_eq!(matched["repo_alignment"]["current_strategy_fingerprint"], initial_fp);
    assert_eq!(matched["repo_alignment"]["strategy_fingerprint_status"], "matched");

    // Unstaged edit in src/ -> fails closed on fingerprint match without failing exit code.
    fs::write(git_repo.join("src/lib.rs"), b"pub fn x() -> u32 { 2 }\n").unwrap();
    let dirty = baseline::verify_baseline_file(&base_file, Some(&git_repo)).unwrap();
    assert_eq!(dirty["status"], "valid_baseline");
    assert_eq!(dirty["repo_alignment"]["matches_strategy_fingerprint"], false);
    assert_eq!(
        dirty["repo_alignment"]["strategy_fingerprint_status"],
        "dirty_worktree_unstaged_or_untracked"
    );

    // Stage & commit edit in src/ -> reports diverged with new fingerprint, still valid_baseline.
    run_git(&["add", "src/lib.rs"]);
    run_git(&["commit", "-q", "-m", "bump src"]);
    let new_fp = crate::fingerprint::strategy_fingerprint_in(&git_repo, None).unwrap();
    assert_ne!(new_fp, initial_fp);
    let diverged = baseline::verify_baseline_file(&base_file, Some(&git_repo)).unwrap();
    assert_eq!(diverged["status"], "valid_baseline");
    assert_eq!(
        diverged["repo_alignment"]["status"],
        "matches_incumbent_pinned_files"
    );
    assert_eq!(
        diverged["repo_alignment"]["matches_strategy_fingerprint"],
        false
    );
    assert_eq!(diverged["repo_alignment"]["current_strategy_fingerprint"], new_fp);
    assert_eq!(
        diverged["repo_alignment"]["strategy_fingerprint_status"],
        "diverged"
    );

    // Non-git temp dir reports unavailable (null) without walking up or failing.
    let non_git = tmp.path().join("non-git");
    copy_pinned_repo_files(&non_git);
    let unavail = baseline::verify_baseline_file(&base_file, Some(&non_git)).unwrap();
    assert!(unavail["repo_alignment"]["matches_strategy_fingerprint"].is_null());
    assert_eq!(
        unavail["repo_alignment"]["strategy_fingerprint_status"],
        "unavailable"
    );
}

