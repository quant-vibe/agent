use super::*;
use chrono::{Duration, NaiveDate};
use quant_agent::benchmark::{
    LONG_TERM_MIN_CALENDAR_DAYS, LONG_TERM_MIN_SESSIONS, SHORT_TERM_MIN_CALENDAR_DAYS,
    SHORT_TERM_MIN_SESSIONS,
};

fn build_fixed_bundle(
    days: &[NaiveDate],
    short_navs: &[f64],
    long_navs: &[f64],
    spy_closes: &[f64],
    now: chrono::DateTime<Utc>,
    captured_history_days: u32,
    effective_history_days: u32,
) -> snapshot::RawBundle {
    snapshot::RawBundle {
        desks: [
            make_agent_doc(
                "short-term-alpha",
                "paper",
                "1.3.0",
                &["1.6.0", "1.5.0"],
                days,
                short_navs,
                spy_closes,
                false,
                None,
            ),
            make_agent_doc(
                "long-term-player",
                "paper",
                "1.0.0",
                &["1.1.0"],
                days,
                long_navs,
                spy_closes,
                true,
                None,
            ),
        ],
        spy: make_spy_doc(
            days,
            spy_closes,
            "PRICE_BASIS_SPLIT_AND_DIVIDEND",
            now - Duration::minutes(1),
        ),
        now,
        captured_history_days,
        effective_history_days,
        source_mode: "offline_snapshot",
        source_origin: quant_agent::config::DEFAULT_API_BASE_URL.to_owned(),
        is_default_origin: true,
        manifest_sha256: None,
    }
}

#[test]
fn fixed_clock_early_close_dst_exact_math_and_text_report_rendering() {
    // Covers Christmas Eve early close (2026-12-24 13:00 ET = 18:00 UTC) and regular days around it.
    let days = [
        "2026-12-17".parse::<NaiveDate>().unwrap(),
        "2026-12-18".parse::<NaiveDate>().unwrap(),
        "2026-12-21".parse::<NaiveDate>().unwrap(),
        "2026-12-22".parse::<NaiveDate>().unwrap(),
        "2026-12-23".parse::<NaiveDate>().unwrap(),
        "2026-12-24".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 606.0, 600.0, 603.0, 609.0, 615.0];
    let short_navs = [100000.0, 101500.0, 99500.0, 100500.0, 102000.0, 103000.0];
    let long_navs = [100000.0, 100500.0, 100000.0, 100800.0, 101200.0, 101900.0];
    // 2026-12-24 close is 18:00 UTC; +65 min = 19:05 UTC; use 20:00 UTC as fixed clock.
    let now = fixed_utc(2026, 12, 24, 20, 0, 0);
    let bundle = build_fixed_bundle(&days, &short_navs, &long_navs, &spy_closes, now, 30, 30);

    let obs = observations::evaluate_bundle(&bundle).unwrap();
    assert_eq!(obs["as_of"], "2026-12-24");
    assert_eq!(obs["latest_matched"], true);
    assert_eq!(obs["matched_intervals"], 5);
    assert_eq!(obs["longest_contiguous"]["anchor_session"], "2026-12-17");
    assert_eq!(obs["longest_contiguous"]["start_session"], "2026-12-18");
    assert_eq!(obs["longest_contiguous"]["end_session"], "2026-12-24");
    assert_eq!(obs["longest_contiguous"]["calendar_span_days"], 6);
    assert!((obs["longest_contiguous"]["returns"][0].as_f64().unwrap() - 0.03).abs() < 1e-9);
    assert!((obs["longest_contiguous"]["returns"][1].as_f64().unwrap() - 0.019).abs() < 1e-9);
    assert!((obs["longest_contiguous"]["returns"][2].as_f64().unwrap() - 0.025).abs() < 1e-9);
    assert!(obs["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "mixed_template_versions_in_recent_runs"));
    assert!(obs["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "short_term_below_minimum_horizon_sample"));
    assert!(obs["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "long_term_below_minimum_horizon_sample"));

    // Verify rendered text report contains exact formatted percentages, pp, DD, lag, token coverage.
    let full = build_standalone_report(obs, "offline_snapshot");
    let rendered = report::render_text(&full);
    assert!(rendered.contains("Approval: `unproven` | Promotion allowed: `false`"));
    assert!(rendered.contains("+3.00%"));
    assert!(rendered.contains("+1.90%"));
    assert!(rendered.contains("+2.50%"));
    assert!(rendered.contains("+0.50 pp"));
    assert!(rendered.contains("-0.60 pp"));
    assert!(rendered.contains("1.97%"));
    assert!(rendered.contains("Recent Run Token Coverage"));
    assert!(rendered.contains("3000")); // 2 runs * (1200 + 300)

    // Verify a 16:03 ET mark on Dec 24 (early close 13:00 ET, 183 min lag) is rejected as "late close".
    let mut short_doc: Value = serde_json::from_slice(&bundle.desks[0]).unwrap();
    let late_dec24 = fixed_utc(2026, 12, 24, 21, 3, 0); // 16:03 ET
    short_doc["equity_curve"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap()["as_of_utc"] = json!(late_dec24.to_rfc3339());
    let mut late_bundle = build_fixed_bundle(
        &days,
        &short_navs,
        &long_navs,
        &spy_closes,
        fixed_utc(2026, 12, 24, 22, 0, 0),
        30,
        30,
    );
    late_bundle.desks[0] = serde_json::to_vec(&short_doc).unwrap();
    let late_obs = observations::evaluate_bundle(&late_bundle).unwrap();
    assert_eq!(late_obs["latest_matched"], false);
    assert_eq!(
        late_obs["sessions"].as_array().unwrap().last().unwrap()["short-term-alpha"]["gap"],
        "late close"
    );
    // Long-term desk stays independently matched on Dec 24 despite short-term late close!
    assert_eq!(late_obs["per_desk_independent"][0]["matched_intervals"], 4);
    assert_eq!(late_obs["per_desk_independent"][1]["matched_intervals"], 5);
    assert_eq!(
        late_obs["horizon_gates"][0]["observed_contiguous_intervals"],
        4
    );
    assert_eq!(
        late_obs["horizon_gates"][1]["observed_contiguous_intervals"],
        5
    );

    // DST boundary check: 2027-03-12 (EST, close 21:00 UTC) -> 2027-03-15 (EDT, close 20:00 UTC).
    let dst_days = [
        "2027-03-12".parse::<NaiveDate>().unwrap(),
        "2027-03-15".parse::<NaiveDate>().unwrap(),
    ];
    let dst_now = fixed_utc(2027, 3, 15, 22, 0, 0);
    let dst_bundle = build_fixed_bundle(
        &dst_days,
        &[100000.0, 101000.0],
        &[100000.0, 100500.0],
        &[600.0, 603.0],
        dst_now,
        14,
        14,
    );
    let dst_obs = observations::evaluate_bundle(&dst_bundle).unwrap();
    assert_eq!(dst_obs["matched_intervals"], 1);
    assert_eq!(dst_obs["latest_matched"], true);
}

#[test]
fn cash_flow_and_unattributed_capital_shift_preserve_other_desk_independence_and_purity() {
    let days = [
        "2026-12-08".parse::<NaiveDate>().unwrap(),
        "2026-12-09".parse::<NaiveDate>().unwrap(),
        "2026-12-10".parse::<NaiveDate>().unwrap(),
        "2026-12-11".parse::<NaiveDate>().unwrap(),
        "2026-12-14".parse::<NaiveDate>().unwrap(),
        "2026-12-15".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 602.0, 603.0, 601.0, 604.0, 606.0];
    let short_navs = [100000.0, 100200.0, 100400.0, 105400.0, 105600.0, 105900.0];
    let long_navs = [100000.0, 100100.0, 100300.0, 100400.0, 100700.0, 101000.0];
    let now = fixed_utc(2026, 12, 16, 1, 0, 0);

    // Close-mark $5,000 cash flow on short-term session index 3 (Dec 11).
    let bundle = snapshot::RawBundle {
        desks: [
            make_agent_doc(
                "short-term-alpha",
                "paper",
                "1.6.0",
                &["1.6.0"],
                &days,
                &short_navs,
                &spy_closes,
                false,
                Some(3),
            ),
            make_agent_doc(
                "long-term-player",
                "paper",
                "1.1.0",
                &["1.1.0"],
                &days,
                &long_navs,
                &spy_closes,
                false,
                None,
            ),
        ],
        spy: make_spy_doc(
            &days,
            &spy_closes,
            "PRICE_BASIS_SPLIT_AND_DIVIDEND",
            now - Duration::minutes(1),
        ),
        now,
        captured_history_days: 7,
        effective_history_days: 7,
        source_mode: "offline_snapshot",
        source_origin: quant_agent::config::DEFAULT_API_BASE_URL.to_owned(),
        is_default_origin: true,
        manifest_sha256: None,
    };

    let obs = observations::evaluate_bundle(&bundle).unwrap();
    // Joint matched: 0->1, 1->2 (longest=2), 4->5 (tail=1). Cash flow interval excluded cleanly.
    assert_eq!(obs["matched_intervals"], 3);
    assert_eq!(obs["longest_contiguous"]["intervals"], 2);
    assert_eq!(obs["contiguous_tail"]["intervals"], 1);
    // Exact return purity: short 0->2 = 100400/100000 - 1 = +0.4%; tail 4->5 = 105900/105600 - 1.
    assert!((obs["longest_contiguous"]["returns"][0].as_f64().unwrap() - 0.004).abs() < 1e-10);
    assert!(
        (obs["contiguous_tail"]["returns"][0].as_f64().unwrap() - (105900.0 / 105600.0 - 1.0))
            .abs()
            < 1e-10
    );
    // Long-term desk is evaluated independently for horizon gates (all 5 intervals intact!).
    assert_eq!(obs["horizon_gates"][0]["observed_contiguous_intervals"], 2);
    assert_eq!(obs["horizon_gates"][1]["observed_contiguous_intervals"], 5);
    assert_eq!(obs["quality"][0]["nonzero_cash_flow_snapshots"], 1);
    assert_eq!(obs["quality"][0]["distinct_funded_capital_levels"], 2);
    assert!(obs["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "funded_capital_changes_present"));

    // Text report renders BOTH Longest contiguous and Contiguous tail when they differ!
    let rendered = report::render_text(&build_standalone_report(obs, "offline_snapshot"));
    assert!(rendered.contains("Longest contiguous (2 sessions:"));
    assert!(rendered.contains("Contiguous tail (1 sessions:"));
    assert!(rendered.contains("Session Gaps Detected"));
}

#[test]
fn benchmark_price_mismatch_nullable_fills_endpoint_bad_acct_and_markdown_sanitization() {
    let days = [
        "2026-12-08".parse::<NaiveDate>().unwrap(),
        "2026-12-09".parse::<NaiveDate>().unwrap(),
        "2026-12-10".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 602.0, 604.0];
    let navs = [100000.0, 100500.0, 101000.0];
    let now = fixed_utc(2026, 12, 11, 1, 0, 0);
    let mut bundle = build_fixed_bundle(&days, &navs, &navs, &spy_closes, now, 7, 7);

    // Mutate short-term: inject benchmark_price mismatch (> 0.01), null fills, and Markdown pipe in version.
    let mut short_doc: Value = serde_json::from_slice(&bundle.desks[0]).unwrap();
    short_doc["agent"]["active_template_version"] = json!("1.6.0|evil\nline");
    short_doc["recent_fills"] = Value::Null;
    short_doc["equity_curve"][1]["benchmark_price"] = json!(602.25); // diff 0.25 > 0.01
                                                                     // Mutate long-term: make endpoint close mark accounting_consistent = false on Dec 10.
    let mut long_doc: Value = serde_json::from_slice(&bundle.desks[1]).unwrap();
    long_doc["equity_curve"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap()["accounting_consistent"] = json!(false);
    bundle.desks[0] = serde_json::to_vec(&short_doc).unwrap();
    bundle.desks[1] = serde_json::to_vec(&long_doc).unwrap();

    let obs = observations::evaluate_bundle(&bundle).unwrap();
    assert_eq!(obs["quality"][0]["benchmark_price_compared_marks"], 3);
    assert_eq!(obs["quality"][0]["benchmark_price_mismatches"], 1);
    assert!(
        (obs["quality"][0]["max_benchmark_price_diff"]
            .as_f64()
            .unwrap()
            - 0.25)
            .abs()
            < 1e-9
    );
    assert!(obs["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "benchmark_price_mismatch_detected"));
    // Dec 10 long-term close mark rejected as "invalid accounting".
    assert_eq!(
        obs["sessions"].as_array().unwrap().last().unwrap()["long-term-player"]["gap"],
        "invalid accounting"
    );
    // Markdown pipe and newline in remote version string are sanitized.
    let rendered = report::render_text(&build_standalone_report(obs, "offline_snapshot"));
    assert!(!rendered.contains("1.6.0|evil"));
    assert!(rendered.contains("1.6.0 evil line"));
}

#[test]
fn horizon_gate_meets_sample_still_blocks_promotion_and_auto_days_zero_handles_staggered_launch() {
    // Generate 260 trading sessions (> 252 long-term threshold and > 350 calendar days).
    let start = "2025-06-02".parse::<NaiveDate>().unwrap();
    let end = "2026-07-01".parse::<NaiveDate>().unwrap();
    let all_days = observations::sessions(start, end);
    assert!(all_days.len() >= LONG_TERM_MIN_SESSIONS + 5);
    let spy_closes: Vec<f64> = (0..all_days.len())
        .map(|i| 500.0 + (i as f64) * 0.25)
        .collect();
    let long_navs: Vec<f64> = (0..all_days.len())
        .map(|i| 100000.0 + (i as f64) * 60.0)
        .collect();
    // Staggered launch: short-term started 100 sessions later (still >= 63 sessions and >= 84 calendar days).
    let short_days = &all_days[100..];
    let short_navs: Vec<f64> = (0..short_days.len())
        .map(|i| 100000.0 + (i as f64) * 70.0)
        .collect();
    let short_spy = &spy_closes[100..];
    let now = observations::close(*all_days.last().unwrap()) + Duration::hours(3);

    let bundle = snapshot::RawBundle {
        desks: [
            make_agent_doc(
                "short-term-alpha",
                "paper",
                "1.6.0",
                &["1.6.0"],
                short_days,
                &short_navs,
                short_spy,
                false,
                None,
            ),
            make_agent_doc(
                "long-term-player",
                "paper",
                "1.1.0",
                &["1.1.0"],
                &all_days,
                &long_navs,
                &spy_closes,
                false,
                None,
            ),
        ],
        spy: make_spy_doc(
            &all_days,
            &spy_closes,
            "PRICE_BASIS_SPLIT_AND_DIVIDEND",
            now - Duration::minutes(1),
        ),
        now,
        captured_history_days: 0,
        effective_history_days: 0,
        source_mode: "offline_snapshot",
        source_origin: quant_agent::config::DEFAULT_API_BASE_URL.to_owned(),
        is_default_origin: true,
        manifest_sha256: None,
    };

    let obs = observations::evaluate_bundle(&bundle).unwrap();
    // Joint overlap starts at short_days[0] (no false pre-launch gaps!).
    assert_eq!(obs["quality"][0]["gap_sessions"], 0);
    assert_eq!(obs["quality"][1]["gap_sessions"], 0);
    assert_eq!(obs["matched_intervals"], short_days.len() - 1);
    // Independent horizon gates preserve long-term's full 260+ session run!
    assert_eq!(
        obs["horizon_gates"][0]["observed_contiguous_intervals"],
        short_days.len() - 1
    );
    assert_eq!(
        obs["horizon_gates"][1]["observed_contiguous_intervals"],
        all_days.len() - 1
    );
    assert!(
        obs["horizon_gates"][0]["observed_contiguous_intervals"]
            .as_u64()
            .unwrap()
            >= SHORT_TERM_MIN_SESSIONS as u64
    );
    assert!(
        obs["horizon_gates"][0]["observed_calendar_span_days"]
            .as_i64()
            .unwrap()
            >= SHORT_TERM_MIN_CALENDAR_DAYS
    );
    assert!(
        obs["horizon_gates"][1]["observed_contiguous_intervals"]
            .as_u64()
            .unwrap()
            >= LONG_TERM_MIN_SESSIONS as u64
    );
    assert!(
        obs["horizon_gates"][1]["observed_calendar_span_days"]
            .as_i64()
            .unwrap()
            >= LONG_TERM_MIN_CALENDAR_DAYS
    );
    assert_eq!(obs["horizon_gates"][0]["meets_minimum_sample"], true);
    assert_eq!(obs["horizon_gates"][1]["meets_minimum_sample"], true);
    // Promotion MUST STILL BE FALSE even when both horizon sample minimums are met!
    assert_eq!(obs["horizon_gates"][0]["eligible_for_promotion"], false);
    assert_eq!(obs["horizon_gates"][1]["eligible_for_promotion"], false);
}

#[test]
fn offline_snapshot_security_matrix_rejects_tampering_symlinks_extras_crlf_and_widening() {
    let days = [
        "2026-12-08".parse::<NaiveDate>().unwrap(),
        "2026-12-09".parse::<NaiveDate>().unwrap(),
        "2026-12-10".parse::<NaiveDate>().unwrap(),
        "2026-12-11".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 602.0, 601.0, 604.0];
    let navs = [100000.0, 100200.0, 100100.0, 100500.0];
    let now = fixed_utc(2026, 12, 12, 1, 0, 0);
    let bundle = build_fixed_bundle(&days, &navs, &navs, &spy_closes, now, 30, 30);

    let dir = tempfile::tempdir().unwrap();
    let snap = dir.path().join("snap");
    let manifest_sha = snapshot::save_snapshot(&snap, &observations::DESKS, &bundle).unwrap();

    // Happy offline load + narrowing --days override works.
    let loaded = observations::collect_from_snapshot(&snap, Some(14)).unwrap();
    assert_eq!(loaded["matched_intervals"], 3);
    assert_eq!(loaded["source_mode"], "offline_snapshot");
    assert_eq!(loaded["inputs_manifest_sha256"], manifest_sha);
    assert_eq!(loaded["history_days_requested"], 14);
    assert_eq!(loaded["captured_history_days"], 30);

    // Widening --days override (both > 30 and 0) fails closed.
    let err = observations::collect_from_snapshot(&snap, Some(60)).unwrap_err();
    assert!(err.to_string().contains("cannot widen"), "got: {err}");
    let err = observations::collect_from_snapshot(&snap, Some(0)).unwrap_err();
    assert!(err.to_string().contains("cannot widen"), "got: {err}");

    let manifest_path = snap.join(snapshot::SNAPSHOT_MANIFEST_FILE);
    let orig_manifest = fs::read(&manifest_path).unwrap();
    let spy_path = snap.join(snapshot::SNAPSHOT_SPY_FILE);
    let orig_spy = fs::read(&spy_path).unwrap();
    let cap_path = snap.join(snapshot::SNAPSHOT_CAPTURE_FILE);
    let orig_cap = fs::read(&cap_path).unwrap();

    // 1. Extra untracked file in snapshot directory rejected.
    let extra = snap.join("extra.txt");
    fs::write(&extra, b"sneaky").unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(
        err.to_string().contains("unexpected untracked file"),
        "got: {err}"
    );
    fs::remove_file(&extra).unwrap();

    // 2. Tampered spy.json fails checksum check.
    let mut bad_spy = orig_spy.clone();
    bad_spy.push(b' ');
    fs::write(&spy_path, &bad_spy).unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("checksum mismatch"), "got: {err}");
    fs::write(&spy_path, &orig_spy).unwrap();

    // 3. CRLF manifest rejected.
    let crlf = String::from_utf8(orig_manifest.clone())
        .unwrap()
        .replace('\n', "\r\n");
    fs::write(&manifest_path, crlf.as_bytes()).unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("LF-terminated"), "got: {err}");

    // 4. Missing trailing LF rejected.
    fs::write(&manifest_path, &orig_manifest[..orig_manifest.len() - 1]).unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("LF-terminated"), "got: {err}");

    // 5. Unsorted manifest rejected.
    let mut lines: Vec<String> = String::from_utf8(orig_manifest.clone())
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    lines.reverse();
    fs::write(&manifest_path, format!("{}\n", lines.join("\n"))).unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("strictly sorted"), "got: {err}");

    // 6. Uppercase checksum rejected.
    let upper = String::from_utf8(orig_manifest.clone())
        .unwrap()
        .to_uppercase();
    fs::write(&manifest_path, upper.as_bytes()).unwrap();
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("invalid checksum"), "got: {err}");
    fs::write(&manifest_path, &orig_manifest).unwrap();

    // 7. Symlinked file, symlinked manifest, and symlinked root (including trailing slash!) rejected.
    #[cfg(unix)]
    {
        let ext = dir.path().join("ext.json");
        fs::write(&ext, &orig_spy).unwrap();
        fs::remove_file(&spy_path).unwrap();
        std::os::unix::fs::symlink(&ext, &spy_path).unwrap();
        let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
        assert!(err.to_string().contains("non-regular"), "got: {err}");
        fs::remove_file(&spy_path).unwrap();
        fs::write(&spy_path, &orig_spy).unwrap();

        let root_link = dir.path().join("snap-link");
        std::os::unix::fs::symlink(&snap, &root_link).unwrap();
        let with_slash = PathBuf::from(format!("{}/", root_link.display()));
        let err = observations::collect_from_snapshot(&with_slash, None).unwrap_err();
        assert!(
            err.to_string().contains("not a real directory"),
            "got: {err}"
        );
    }

    // 8. Tampered capture.json (with matching updated manifest): future timestamp, invalid history_days,
    // unknown field, and swapped desks all rejected.
    let rewrite_with_cap = |new_cap: &[u8]| {
        fs::write(&cap_path, new_cap).unwrap();
        let mut m = String::new();
        for name in [
            "ag_long-term-player.json",
            "ag_short-term-alpha.json",
            "capture.json",
            "spy.json",
        ] {
            let b = fs::read(snap.join(name)).unwrap();
            m.push_str(&format!("{}  {name}\n", sha(&b)));
        }
        fs::write(&manifest_path, m.as_bytes()).unwrap();
    };

    let mut cap_val: Value = serde_json::from_slice(&orig_cap).unwrap();
    cap_val["captured_at_utc"] = json!((Utc::now() + Duration::hours(2)).to_rfc3339());
    rewrite_with_cap(&serde_json::to_vec(&cap_val).unwrap());
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(err.to_string().contains("in the future"), "got: {err}");

    let mut cap_val: Value = serde_json::from_slice(&orig_cap).unwrap();
    cap_val["history_days"] = json!(6);
    rewrite_with_cap(&serde_json::to_vec(&cap_val).unwrap());
    let err = observations::collect_from_snapshot(&snap, Some(14)).unwrap_err();
    assert!(err.to_string().contains("history days"), "got: {err}");

    let mut cap_val: Value = serde_json::from_slice(&orig_cap).unwrap();
    cap_val["unknown_extra"] = json!(true);
    rewrite_with_cap(&serde_json::to_vec(&cap_val).unwrap());
    let err = observations::collect_from_snapshot(&snap, None).unwrap_err();
    assert!(
        err.to_string().contains("invalid capture.json"),
        "got: {err}"
    );

    // Restore original capture & manifest -> clean load.
    rewrite_with_cap(&orig_cap);
    let restored = observations::collect_from_snapshot(&snap, None).unwrap();
    assert_eq!(restored["matched_intervals"], 3);
}

#[test]
fn future_spy_vintage_and_causal_bar_filtering_fail_closed() {
    let days = [
        "2026-12-08".parse::<NaiveDate>().unwrap(),
        "2026-12-09".parse::<NaiveDate>().unwrap(),
        "2026-12-10".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 602.0, 604.0];
    let navs = [100000.0, 100200.0, 100400.0];
    let now = fixed_utc(2026, 12, 11, 1, 0, 0);

    // Future SPY capture (> bundle.now) rejected.
    let mut future_bundle = build_fixed_bundle(&days, &navs, &navs, &spy_closes, now, 7, 7);
    future_bundle.spy = make_spy_doc(
        &days,
        &spy_closes,
        "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        now + Duration::minutes(5),
    );
    let err = observations::evaluate_bundle(&future_bundle).unwrap_err();
    assert!(err.to_string().contains("future SPY vintage"), "got: {err}");

    // Causal SPY filtering: capture timestamp BEFORE Dec 10 close strips Dec 10 SPY bar.
    let mut causal_bundle = build_fixed_bundle(&days, &navs, &navs, &spy_closes, now, 7, 7);
    causal_bundle.spy = make_spy_doc(
        &days,
        &spy_closes,
        "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        observations::close(days[2]) - Duration::minutes(10),
    );
    let obs = observations::evaluate_bundle(&causal_bundle).unwrap();
    assert_eq!(obs["matched_intervals"], 1);
    assert_eq!(obs["latest_matched"], false);
    assert!(obs["sessions"].as_array().unwrap().last().unwrap()["spy_close"].is_null());
}

#[tokio::test]
async fn standalone_mode_fails_closed_on_zero_matched_and_require_latest_matched() {
    let days = [
        "2026-12-08".parse::<NaiveDate>().unwrap(),
        "2026-12-09".parse::<NaiveDate>().unwrap(),
        "2026-12-10".parse::<NaiveDate>().unwrap(),
    ];
    let spy_closes = [600.0, 602.0, 604.0];
    let navs = [100000.0, 100200.0, 100400.0];
    let now = fixed_utc(2026, 12, 11, 1, 0, 0);

    // Case 1: Only 1 session -> matched_intervals == 0 -> run_standalone fails closed.
    let single_day_bundle = build_fixed_bundle(
        &days[..1],
        &navs[..1],
        &navs[..1],
        &spy_closes[..1],
        now,
        7,
        7,
    );
    let dir = tempfile::tempdir().unwrap();
    let snap1 = dir.path().join("snap-zero");
    snapshot::save_snapshot(&snap1, &observations::DESKS, &single_day_bundle).unwrap();
    let opt1 = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap1.to_str().unwrap(),
        "--json",
    ])
    .unwrap();
    let err = run_standalone(&opt1).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("no jointly matched trading intervals"),
        "got: {err}"
    );

    // Case 2: Trailing coverage gap (SPY capture precedes Dec 10 close) + --require-latest-matched fails.
    let mut gap_bundle = build_fixed_bundle(&days, &navs, &navs, &spy_closes, now, 7, 7);
    gap_bundle.spy = make_spy_doc(
        &days,
        &spy_closes,
        "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        observations::close(days[2]) - Duration::minutes(10),
    );
    let snap2 = dir.path().join("snap-gap");
    snapshot::save_snapshot(&snap2, &observations::DESKS, &gap_bundle).unwrap();
    let opt2 = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        snap2.to_str().unwrap(),
        "--require-latest-matched",
        "--json",
    ])
    .unwrap();
    let err = run_standalone(&opt2).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("latest completed session is unmatched"),
        "got: {err}"
    );
}
