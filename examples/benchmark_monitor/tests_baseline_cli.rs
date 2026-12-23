use super::*;
use crate::tests::tests_baseline::{
    copy_pinned_repo_files, make_sample_snapshot, repo_root, valid_params,
};
use crate::{baseline, baseline_ops};
use std::path::PathBuf;

#[test]
fn validate_build_params_negative_matrix_ledger_and_bundle_parity() {
    let tmp = tempfile::tempdir().unwrap();
    let temp_repo = tmp.path().join("repo");
    copy_pinned_repo_files(&temp_repo);
    let dest = tmp.path().join("new-base.json");

    // 64-hex SHA-256 commit is valid.
    let mut sha256_params = valid_params(&temp_repo);
    sha256_params.git_commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    baseline_ops::validate_build_params(&sha256_params, &dest).unwrap();

    // Bad --baseline-id variants
    for bad_id in [
        "",
        "UpperCase",
        "-leading",
        "trailing-",
        "has/slash",
        &"a".repeat(65),
    ] {
        let mut p = valid_params(&temp_repo);
        p.baseline_id = bad_id;
        let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
        assert!(
            err.to_string().contains("--baseline-id"),
            "id `{bad_id}`: {err}"
        );
    }

    // Bad --incumbent-commit variants
    for bad_sha in ["short", &"0".repeat(40), &"A".repeat(40)] {
        let mut p = valid_params(&temp_repo);
        p.git_commit = bad_sha;
        let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
        assert!(
            err.to_string().contains("--incumbent-commit"),
            "sha `{bad_sha}`: {err}"
        );
    }

    // Bad --strategy-fingerprint
    let mut p = valid_params(&temp_repo);
    p.strategy_fingerprint = "0000000000000000000000000000000000000000000000000000000000000000";
    let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
    assert!(err.to_string().contains("--strategy-fingerprint"), "{err}");

    // Duplicate ledger IDs
    let mut p = valid_params(&temp_repo);
    p.long_term_ledger_id = p.short_term_ledger_id;
    let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
    assert!(err.to_string().contains("duplicate"), "{err}");

    // Swapped desk ledger IDs (wrong mandate) & nonexistent ledger ID & stale fingerprint
    let mut p = valid_params(&temp_repo);
    p.short_term_ledger_id = "ownership-008";
    p.long_term_ledger_id = "tactical-008";
    let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
    assert!(err.to_string().contains("mandate mismatch"), "{err}");

    let mut p = valid_params(&temp_repo);
    p.short_term_ledger_id = "tactical-999";
    let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
    assert!(
        err.to_string()
            .contains("not found in docs/studies/ledger.json"),
        "{err}"
    );

    let mut p = valid_params(&temp_repo);
    p.strategy_fingerprint = "1111111111111111111111111111111111111111111111111111111111111111";
    let err = baseline_ops::validate_build_params(&p, &dest).unwrap_err();
    assert!(
        err.to_string().contains("after_source does not match"),
        "{err}"
    );

    // Missing destination parent directory rejected upfront
    let missing_parent_dest = tmp.path().join("no-such-dir/base.json");
    let err = baseline_ops::validate_build_params(&valid_params(&temp_repo), &missing_parent_dest)
        .unwrap_err();
    assert!(
        err.to_string().contains("parent directory does not exist"),
        "{err}"
    );

    // Symlinked destination parent and symlinked --repo-root (with trailing /) rejected upfront
    #[cfg(unix)]
    {
        let real_out = tmp.path().join("real-out");
        fs::create_dir(&real_out).unwrap();
        let sym_out = tmp.path().join("sym-out");
        std::os::unix::fs::symlink(&real_out, &sym_out).unwrap();
        let err = baseline_ops::validate_build_params(
            &valid_params(&temp_repo),
            &sym_out.join("base.json"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("not a real directory"), "{err}");

        let sym_repo = tmp.path().join("sym-repo");
        std::os::unix::fs::symlink(&temp_repo, &sym_repo).unwrap();
        let slash_sym_repo = PathBuf::from(format!("{}/", sym_repo.display()));
        let err =
            baseline_ops::validate_build_params(&valid_params(&slash_sym_repo), &dest).unwrap_err();
        assert!(err.to_string().contains("not a real directory"), "{err}");
    }

    // On-disk template modified relative to compiled binary bundle fails closed
    let skewed_repo = tmp.path().join("skewed-repo");
    copy_pinned_repo_files(&skewed_repo);
    let tpl_path = skewed_repo.join("templates/system-short-term-alpha.md");
    let mut body = fs::read_to_string(&tpl_path).unwrap();
    body.push_str("\n<!-- differs from compiled binary -->\n");
    fs::write(&tpl_path, body).unwrap();
    let err = baseline_ops::validate_build_params(&valid_params(&skewed_repo), &dest).unwrap_err();
    assert!(
        err.to_string()
            .contains("differs from compiled binary bundle"),
        "{err}"
    );

    // Malformed template slug fails closed
    fs::write(
        &tpl_path,
        "---\nslug: wrong-slug\nname: X\nsummary: Y\ncategory: Z\nversion: 1.0.0\n---\nbody\n",
    )
    .unwrap();
    let err = baseline_ops::validate_build_params(&valid_params(&skewed_repo), &dest).unwrap_err();
    assert!(err.to_string().contains("slug mismatch"), "{err}");
}

#[tokio::test]
async fn end_to_end_standalone_baseline_write_compare_and_clobber_guards() {
    let tmp = tempfile::tempdir().unwrap();
    let root = repo_root();
    let base_path = root.join("docs/studies/baselines/baseline-2026-12-23.json");

    // 1. Clap conflict matrix
    for args in [
        vec![
            "benchmark_monitor",
            "--verify-baseline",
            base_path.to_str().unwrap(),
            "--observe-only",
        ],
        vec![
            "benchmark_monitor",
            "--verify-baseline",
            base_path.to_str().unwrap(),
            "--compare-baseline",
            base_path.to_str().unwrap(),
        ],
        vec![
            "benchmark_monitor",
            "--verify-baseline",
            base_path.to_str().unwrap(),
            "--days",
            "45",
        ],
        vec![
            "benchmark_monitor",
            "--verify-baseline",
            base_path.to_str().unwrap(),
            "--baseline-id",
            "x",
        ],
        vec![
            "benchmark_monitor",
            "--state",
            tmp.path().to_str().unwrap(),
            "--repo-root",
            ".",
        ],
        vec![
            "benchmark_monitor",
            "--state",
            tmp.path().to_str().unwrap(),
            "--baseline-id",
            "x",
        ],
        vec![
            "benchmark_monitor",
            "--observe-only",
            "--write-baseline",
            tmp.path().join("b.json").to_str().unwrap(),
        ],
    ] {
        assert!(
            Options::try_parse_from(&args).is_err(),
            "expected clap error for {args:?}"
        );
    }

    // 2. --repo-root without --write-baseline fails upfront
    let bad_repo_opt =
        Options::try_parse_from(["benchmark_monitor", "--observe-only", "--repo-root", "."])
            .unwrap();
    let err = run_standalone(&bad_repo_opt).await.unwrap_err();
    assert!(
        err.to_string().contains("--repo-root is only valid"),
        "{err}"
    );

    // 3. --write-baseline without snapshot fails upfront
    let no_snap_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--observe-only",
        "--write-baseline",
        tmp.path().join("new-base.json").to_str().unwrap(),
        "--baseline-id",
        "baseline-test",
        "--incumbent-commit",
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        "--strategy-fingerprint",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        "--short-term-ledger-id",
        "tactical-008",
        "--long-term-ledger-id",
        "ownership-008",
        "--repo-root",
        root.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&no_snap_opt).await.unwrap_err();
    assert!(err.to_string().contains("inputs_manifest_sha256"), "{err}");

    // 4. Create a real snapshot for end-to-end --write-baseline & --compare-baseline runs
    let days = vec![
        NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 3).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 4).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 5).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 6).unwrap(),
        NaiveDate::from_ymd_opt(2026, 3, 9).unwrap(),
    ];
    let snap = tmp.path().join("snap-ok");
    make_sample_snapshot(
        &snap,
        &days,
        &[
            100_000.0, 101_000.0, 99_500.0, 102_000.0, 101_500.0, 103_000.0,
        ],
        &[
            100_000.0, 100_500.0, 100_200.0, 101_100.0, 101_400.0, 102_200.0,
        ],
        &[500.0, 502.5, 499.0, 504.0, 503.0, 507.5],
        fixed_utc(2026, 3, 10, 2, 0, 0),
        "1.6.0",
    );

    // Happy end-to-end --write-baseline with distinct --output
    let written_base = tmp.path().join("frozen-e2e.json");
    let report_out = tmp.path().join("report-e2e.json");
    let write_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--write-baseline",
        written_base.to_str().unwrap(),
        "--baseline-id",
        "baseline-e2e-2026-03-10",
        "--incumbent-commit",
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        "--strategy-fingerprint",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        "--short-term-ledger-id",
        "tactical-008",
        "--long-term-ledger-id",
        "ownership-008",
        "--repo-root",
        root.to_str().unwrap(),
        "--json",
        "--output",
        report_out.to_str().unwrap(),
    ])
    .unwrap();
    run_standalone(&write_opt).await.unwrap();
    assert!(written_base.exists());
    assert!(report_out.exists());

    // Happy end-to-end --compare-baseline
    let cmp_out = tmp.path().join("cmp-e2e.json");
    let cmp_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--compare-baseline",
        written_base.to_str().unwrap(),
        "--json",
        "--output",
        cmp_out.to_str().unwrap(),
    ])
    .unwrap();
    run_standalone(&cmp_opt).await.unwrap();
    let cmp_rep: Value = serde_json::from_slice(&fs::read(&cmp_out).unwrap()).unwrap();
    assert_eq!(cmp_rep["baseline_comparison"]["same_joint_window"], true);
    assert_eq!(cmp_rep["baseline_comparison"]["same_snapshot_inputs"], true);
    assert_eq!(cmp_rep["baseline_comparison"]["is_paired_proof"], false);

    // --output must NOT overwrite --compare-baseline or --verify-baseline or aliased --write-baseline
    let orig_base_bytes = fs::read(&written_base).unwrap();
    let clobber_cmp = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--compare-baseline",
        written_base.to_str().unwrap(),
        "--output",
        written_base.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&clobber_cmp).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("must not overwrite --compare-baseline"),
        "{err}"
    );
    assert_eq!(fs::read(&written_base).unwrap(), orig_base_bytes);

    let sub = tmp.path().join("sub");
    fs::create_dir(&sub).unwrap();
    let aliased_base = sub.join("..").join("frozen-e2e.json");
    let clobber_verify = Options::try_parse_from([
        "benchmark_monitor",
        "--verify-baseline",
        written_base.to_str().unwrap(),
        "--output",
        aliased_base.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_verify_baseline(&written_base, &clobber_verify).unwrap_err();
    assert!(
        err.to_string()
            .contains("must not overwrite --verify-baseline"),
        "{err}"
    );
    assert_eq!(fs::read(&written_base).unwrap(), orig_base_bytes);

    // Aliased --output == --write-baseline (sub/../same.json) rejected upfront
    let collide_a = tmp.path().join("same.json");
    let collide_b = sub.join("..").join("same.json");
    let collide_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--write-baseline",
        collide_a.to_str().unwrap(),
        "--output",
        collide_b.to_str().unwrap(),
        "--baseline-id",
        "baseline-test",
        "--incumbent-commit",
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        "--strategy-fingerprint",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        "--short-term-ledger-id",
        "tactical-008",
        "--long-term-ledger-id",
        "ownership-008",
        "--repo-root",
        root.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&collide_opt).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("--output and --write-baseline must not point to the same path"),
        "{err}"
    );
    assert!(!collide_a.exists());

    // Invalid --output parent fails upfront WITHOUT writing --write-baseline
    let orphan_base = tmp.path().join("must-not-exist.json");
    let bad_out_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--write-baseline",
        orphan_base.to_str().unwrap(),
        "--output",
        tmp.path().join("nonexistent-dir/out.txt").to_str().unwrap(),
        "--baseline-id",
        "baseline-test",
        "--incumbent-commit",
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        "--strategy-fingerprint",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        "--short-term-ledger-id",
        "tactical-008",
        "--long-term-ledger-id",
        "ownership-008",
        "--repo-root",
        root.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&bad_out_opt).await.unwrap_err();
    assert!(
        err.to_string().contains("output parent does not exist"),
        "{err}"
    );
    assert!(!orphan_base.exists());

    // Writing --output or --write-baseline inside --from-snapshot fails upfront
    let inside_snap = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap.to_str().unwrap(),
        "--output",
        snap.join("pollute.json").to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&inside_snap).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("must not target or write inside --from-snapshot"),
        "{err}"
    );

    // --require-latest-matched coverage gap MUST NOT persist --write-baseline
    let snap_gap = tmp.path().join("snap-gap");
    make_sample_snapshot(
        &snap_gap,
        &days,
        &[
            100_000.0, 101_000.0, 99_500.0, 102_000.0, 101_500.0, 103_000.0,
        ],
        &[
            100_000.0, 100_500.0, 100_200.0, 101_100.0, 101_400.0, 102_200.0,
        ],
        &[500.0, 502.5, 499.0, 504.0, 503.0, 507.5],
        fixed_utc(2026, 3, 12, 2, 0, 0), // 2 days after last bar -> latest session 2026-03-11 unmatched
        "1.6.0",
    );
    let gap_base = tmp.path().join("gap-should-not-write.json");
    let gap_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap_gap.to_str().unwrap(),
        "--write-baseline",
        gap_base.to_str().unwrap(),
        "--require-latest-matched",
        "--baseline-id",
        "baseline-gap",
        "--incumbent-commit",
        "5e4182dfe5ddc9af2a45b2f19327d75576be8a22",
        "--strategy-fingerprint",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
        "--short-term-ledger-id",
        "tactical-008",
        "--long-term-ledger-id",
        "ownership-008",
        "--repo-root",
        root.to_str().unwrap(),
    ])
    .unwrap();
    let err = run_standalone(&gap_opt).await.unwrap_err();
    assert!(err.to_string().contains("coverage gap"), "{err}");
    assert!(
        !gap_base.exists(),
        "failed --require-latest-matched must not write baseline"
    );

    // run_verify_baseline with and without --repo-root (text + JSON)
    let txt_no_repo = tmp.path().join("verify-no-repo.txt");
    let opt_no_repo = Options::try_parse_from([
        "benchmark_monitor",
        "--verify-baseline",
        base_path.to_str().unwrap(),
        "--output",
        txt_no_repo.to_str().unwrap(),
    ])
    .unwrap();
    run_verify_baseline(&base_path, &opt_no_repo).unwrap();
    let body_no_repo = fs::read_to_string(&txt_no_repo).unwrap();
    assert!(body_no_repo.contains("baseline_valid id=baseline-2026-12-23"));
    assert!(!body_no_repo.contains("repo_alignment="));

    let txt_with_repo = tmp.path().join("verify-with-repo.txt");
    let opt_with_repo = Options::try_parse_from([
        "benchmark_monitor",
        "--verify-baseline",
        base_path.to_str().unwrap(),
        "--repo-root",
        root.to_str().unwrap(),
        "--output",
        txt_with_repo.to_str().unwrap(),
    ])
    .unwrap();
    run_verify_baseline(&base_path, &opt_with_repo).unwrap();
    let body_with_repo = fs::read_to_string(&txt_with_repo).unwrap();
    assert!(body_with_repo.contains("repo_alignment="));

    let json_out = tmp.path().join("verify.json");
    let verify_json_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--verify-baseline",
        base_path.to_str().unwrap(),
        "--repo-root",
        root.to_str().unwrap(),
        "--json",
        "--output",
        json_out.to_str().unwrap(),
    ])
    .unwrap();
    run_verify_baseline(&base_path, &verify_json_opt).unwrap();
    let parsed: Value = serde_json::from_slice(&fs::read(&json_out).unwrap()).unwrap();
    assert_eq!(parsed["status"], "valid_baseline");
    assert_eq!(parsed["approval"], "unproven");
    assert_eq!(parsed["eligible_for_promotion"], false);
    assert!(baseline::load_baseline(&written_base).is_ok());
}
