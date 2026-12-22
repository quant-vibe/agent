use chrono::{Datelike, Duration, NaiveDate, Weekday};
use quant_agent::benchmark::{
    evaluate_benchmark, format_human_report, handle_benchmark, BenchmarkArgs, BenchmarkInput,
    BenchmarkReturnBasis, BenchmarkVerdict, EvaluationMode, SpySession, TraderSeriesInput,
    TraderSession,
};
use quant_agent::mandate::Mandate;
use tempfile::tempdir;

fn weekday_dates(start: NaiveDate, count: usize) -> Vec<String> {
    let mut out = Vec::with_capacity(count);
    let mut cur = start;
    while out.len() < count {
        if !matches!(cur.weekday(), Weekday::Sat | Weekday::Sun) {
            out.push(cur.format("%Y-%m-%d").to_string());
        }
        cur += Duration::days(1);
    }
    out
}

fn build_valid_dual_trader_input() -> BenchmarkInput {
    let dates = weekday_dates(NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(), 260);
    let spy_sessions: Vec<SpySession> = dates
        .iter()
        .enumerate()
        .map(|(i, d)| SpySession {
            date: d.clone(),
            total_return: if i % 15 == 5 { -0.015 } else { 0.0012 },
        })
        .collect();

    let short_sessions: Vec<TraderSession> = dates
        .iter()
        .enumerate()
        .map(|(i, d)| {
            let gross = if i % 15 == 5 { -0.010 } else { 0.0020 };
            let friction = 0.0003;
            TraderSession {
                date: d.clone(),
                gross_return: gross,
                friction_cost: friction,
                reported_net_return: Some(gross - friction),
            }
        })
        .collect();

    let long_sessions: Vec<TraderSession> = dates
        .iter()
        .enumerate()
        .map(|(i, d)| TraderSession {
            date: d.clone(),
            gross_return: if i % 15 == 5 { -0.012 } else { 0.0018 },
            friction_cost: 0.0001,
            reported_net_return: None,
        })
        .collect();

    BenchmarkInput {
        benchmark_symbol: "spy".to_string(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2025-01-01".to_string(),
        source_id: "broker-ledger-2025".to_string(),
        verification_ref: Some("sha256:external-statement-2025".to_string()),
        spy_sessions,
        traders: vec![
            TraderSeriesInput {
                trader_id: "short-term-alpha".to_string(),
                sessions: short_sessions,
            },
            TraderSeriesInput {
                trader_id: "system-long-term-player".to_string(),
                sessions: long_sessions,
            },
        ],
    }
}

#[test]
fn evaluates_both_traders_on_frozen_matched_window_conditionally() {
    let input = build_valid_dual_trader_input();
    let report = evaluate_benchmark(&input).expect("valid input must succeed");

    assert_eq!(report.check_kind, "conditional_offline_check");
    assert!(!report.auto_promotion_allowed);
    assert_eq!(report.benchmark_symbol, "SPY");
    assert!(report.both_system_traders_present);
    assert!(report.all_traders_conditional_offline_outperformed);
    assert_eq!(report.traders.len(), 2);

    let short = &report.traders[0];
    assert_eq!(short.mandate, Mandate::ShortTerm);
    assert_eq!(short.trader_id, "system-short-term-alpha");
    assert_eq!(short.sample_count, 260);
    assert!(short.eligible_offline);
    assert!(short.beats_spy_net_1x);
    assert!(short.beats_spy_net_2x_stress);
    assert!(short.respects_drawdown_guard);
    assert_eq!(
        short.verdict,
        BenchmarkVerdict::ConditionalOfflineOutperformed
    );
    assert!(short.net_excess_pct_pts > short.stress_2x_excess_pct_pts);
    assert!((short.avg_daily_friction_bps - 3.0).abs() < 1e-9);

    let long = &report.traders[1];
    assert_eq!(long.mandate, Mandate::LongTerm);
    assert_eq!(long.trader_id, "system-long-term-player");
    assert_eq!(long.sample_count, 260);
    assert!(long.eligible_offline);
    assert!(long.respects_drawdown_guard);
    assert_eq!(
        long.verdict,
        BenchmarkVerdict::ConditionalOfflineOutperformed
    );

    let text = format_human_report(&report);
    assert!(text.contains("Conditional Offline"));
    assert!(text.contains("auto_promotion=false"));
    assert!(text.contains("never promises"));
}

#[test]
fn closed_form_compounding_drawdown_and_friction_match_exact_math() {
    let dates = weekday_dates(NaiveDate::from_ymd_opt(2026, 1, 5).unwrap(), 3);
    let input = BenchmarkInput {
        benchmark_symbol: "SPY".to_string(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2026-01-01".to_string(),
        source_id: "closed-form".to_string(),
        verification_ref: Some("audit-ref-1".to_string()),
        spy_sessions: vec![
            SpySession {
                date: dates[0].clone(),
                total_return: 0.10,
            },
            SpySession {
                date: dates[1].clone(),
                total_return: -0.10,
            },
            SpySession {
                date: dates[2].clone(),
                total_return: 0.05,
            },
        ],
        traders: vec![TraderSeriesInput {
            trader_id: "system-short-term-alpha".to_string(),
            sessions: vec![
                TraderSession {
                    date: dates[0].clone(),
                    gross_return: 0.12,
                    friction_cost: 0.01,
                    reported_net_return: Some(0.11),
                },
                TraderSession {
                    date: dates[1].clone(),
                    gross_return: -0.08,
                    friction_cost: 0.01,
                    reported_net_return: Some(-0.09),
                },
                TraderSession {
                    date: dates[2].clone(),
                    gross_return: 0.06,
                    friction_cost: 0.01,
                    reported_net_return: Some(0.05),
                },
            ],
        }],
    };

    let report = evaluate_benchmark(&input).expect("closed-form input must succeed");
    let t = &report.traders[0];
    let exp_spy = (1.10 * 0.90 * 1.05 - 1.0) * 100.0;
    let exp_net = (1.11 * 0.91 * 1.05 - 1.0) * 100.0;
    let exp_2x = (1.10 * 0.90 * 1.04 - 1.0) * 100.0;

    assert!((t.spy_compounded_return_pct - exp_spy).abs() < 1e-9);
    assert!((t.net_compounded_return_pct - exp_net).abs() < 1e-9);
    assert!((t.stress_2x_compounded_return_pct - exp_2x).abs() < 1e-9);
    assert!((t.net_excess_pct_pts - (exp_net - exp_spy)).abs() < 1e-9);
    assert!((t.stress_2x_excess_pct_pts - (exp_2x - exp_spy)).abs() < 1e-9);
    assert!((t.spy_max_drawdown_pct - 10.0).abs() < 1e-9);
    assert!((t.net_max_drawdown_pct - 9.0).abs() < 1e-9);
    assert!((t.stress_2x_max_drawdown_pct - 10.0).abs() < 1e-9);
    assert!((t.sum_daily_friction_bps - 300.0).abs() < 1e-9);
    assert_eq!(t.verdict, BenchmarkVerdict::Ineligible);
    assert!(t
        .ineligibility_reasons
        .iter()
        .any(|r| r.contains("insufficient sessions")));
}

#[test]
fn beats_1x_but_fails_2x_stress_or_drawdown_guard_is_underperformed() {
    let dates = weekday_dates(NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(), 65);
    let stress_fail = BenchmarkInput {
        benchmark_symbol: "SPY".to_string(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2025-01-01".to_string(),
        source_id: "stress-check".to_string(),
        verification_ref: Some("ref-2x".to_string()),
        spy_sessions: dates
            .iter()
            .map(|d| SpySession {
                date: d.clone(),
                total_return: 0.0010,
            })
            .collect(),
        traders: vec![TraderSeriesInput {
            trader_id: "system-short-term-alpha".to_string(),
            sessions: dates
                .iter()
                .map(|d| TraderSession {
                    date: d.clone(),
                    gross_return: 0.0018,
                    friction_cost: 0.0006,
                    reported_net_return: None,
                })
                .collect(),
        }],
    };
    let report = evaluate_benchmark(&stress_fail).expect("valid input");
    let t = &report.traders[0];
    assert!(t.eligible_offline);
    assert!(t.beats_spy_net_1x);
    assert!(!t.beats_spy_net_2x_stress);
    assert_eq!(
        t.verdict,
        BenchmarkVerdict::ConditionalOfflineUnderperformed
    );

    // Drawdown guard failure: beats SPY net at 1x & 2x, but suffers a >5pp excess drawdown vs SPY
    let mut dd_fail = stress_fail;
    dd_fail.traders[0].sessions = dates
        .iter()
        .enumerate()
        .map(|(i, d)| TraderSession {
            date: d.clone(),
            gross_return: if i == 10 {
                -0.12
            } else if i == 11 {
                0.25
            } else {
                0.0020
            },
            friction_cost: 0.0001,
            reported_net_return: None,
        })
        .collect();
    let report = evaluate_benchmark(&dd_fail).expect("valid input");
    let t = &report.traders[0];
    assert!(t.eligible_offline);
    assert!(t.beats_spy_net_1x);
    assert!(t.beats_spy_net_2x_stress);
    assert!(!t.respects_drawdown_guard);
    assert_eq!(
        t.verdict,
        BenchmarkVerdict::ConditionalOfflineUnderperformed
    );
}

#[test]
fn retrospective_unverified_same_day_predeclared_and_zero_cost_cannot_pass() {
    let mut retro = build_valid_dual_trader_input();
    retro.evaluation_mode = EvaluationMode::Retrospective;
    let r = evaluate_benchmark(&retro).expect("computes retrospective metrics");
    assert!(r
        .traders
        .iter()
        .all(|t| t.verdict == BenchmarkVerdict::Ineligible));
    assert!(r.traders[0]
        .ineligibility_reasons
        .iter()
        .any(|s| s.contains("retrospective")));

    let mut unverified = build_valid_dual_trader_input();
    unverified.verification_ref = None;
    let r = evaluate_benchmark(&unverified).expect("computes unverified metrics");
    assert!(r
        .traders
        .iter()
        .all(|t| t.verdict == BenchmarkVerdict::Ineligible));
    assert!(r.traders[0]
        .ineligibility_reasons
        .iter()
        .any(|s| s.contains("unverified")));

    // Same-day predeclared_at == first session date MUST fail (strictly before required)
    let mut same_day = build_valid_dual_trader_input();
    same_day.predeclared_at = "2025-01-02".to_string();
    let r = evaluate_benchmark(&same_day).expect("computes same-day metrics");
    assert!(r
        .traders
        .iter()
        .all(|t| t.verdict == BenchmarkVerdict::Ineligible));
    assert!(r.traders[0]
        .ineligibility_reasons
        .iter()
        .any(|s| s.contains("strictly after predeclared_at")));

    // All-zero friction costs MUST fail eligibility
    let mut zero_cost = build_valid_dual_trader_input();
    for s in &mut zero_cost.traders[0].sessions {
        s.friction_cost = 0.0;
        s.reported_net_return = None;
    }
    let r = evaluate_benchmark(&zero_cost).expect("computes zero-cost metrics");
    assert_eq!(r.traders[0].verdict, BenchmarkVerdict::Ineligible);
    assert!(r.traders[0]
        .ineligibility_reasons
        .iter()
        .any(|s| s.contains("all-zero friction")));
}

#[test]
fn horizon_thresholds_distinguish_short_and_long_term() {
    let dates = weekday_dates(NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(), 100);
    let input = BenchmarkInput {
        benchmark_symbol: "SPY".to_string(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2025-01-01".to_string(),
        source_id: "horizon".to_string(),
        verification_ref: Some("ref-horizon".to_string()),
        spy_sessions: dates
            .iter()
            .map(|d| SpySession {
                date: d.clone(),
                total_return: 0.0005,
            })
            .collect(),
        traders: vec![
            TraderSeriesInput {
                trader_id: "system-short-term-alpha".to_string(),
                sessions: dates
                    .iter()
                    .map(|d| TraderSession {
                        date: d.clone(),
                        gross_return: 0.0015,
                        friction_cost: 0.0002,
                        reported_net_return: None,
                    })
                    .collect(),
            },
            TraderSeriesInput {
                trader_id: "system-long-term-player".to_string(),
                sessions: dates
                    .iter()
                    .map(|d| TraderSession {
                        date: d.clone(),
                        gross_return: 0.0015,
                        friction_cost: 0.0002,
                        reported_net_return: None,
                    })
                    .collect(),
            },
        ],
    };

    let report = evaluate_benchmark(&input).expect("valid input");
    assert_eq!(
        report.traders[0].verdict,
        BenchmarkVerdict::ConditionalOfflineOutperformed
    );
    assert_eq!(report.traders[1].verdict, BenchmarkVerdict::Ineligible);
}

#[test]
fn rejects_subwindow_selection_gaps_dates_bounds_consistency_and_overflow() {
    let base = build_valid_dual_trader_input();

    // Sub-window cherry-picking rejected (trader omits prefix of frozen SPY window)
    let mut bad = base.clone();
    bad.traders[0].sessions.drain(0..100);
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("exact frozen SPY window"));

    let mut bad = base.clone();
    bad.benchmark_symbol = "QQQ".to_string();
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("benchmark_symbol"));

    let mut bad = base.clone();
    bad.benchmark_return_basis = BenchmarkReturnBasis::PriceOnly;
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("total_return"));

    let mut bad = base.clone();
    bad.traders[0].trader_id = "system-value-core".to_string();
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("invalid trader_id"));

    let mut bad = base.clone();
    bad.traders[1].trader_id = "system-short-term-alpha".to_string();
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("duplicate trader"));

    let mut bad = base.clone();
    bad.spy_sessions[1].date = bad.spy_sessions[0].date.clone();
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("duplicate date"));

    let mut bad = base.clone();
    bad.traders[0].sessions.swap(0, 1);
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("unsorted dates"));

    let mut bad = base.clone();
    bad.spy_sessions[0].date = "2025-01-04".to_string();
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("weekend"));

    let mut bad = base.clone();
    bad.traders[0].sessions.push(TraderSession {
        date: "2026-01-02".to_string(),
        gross_return: 0.001,
        friction_cost: 0.0001,
        reported_net_return: None,
    });
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("misaligned date"));

    // Major gap in SPY rejected
    let mut bad = base.clone();
    bad.spy_sessions.drain(5..20);
    bad.traders[0].sessions.drain(5..20);
    bad.traders[1].sessions.drain(5..20);
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("excessive gap"));

    let mut bad = base.clone();
    bad.traders[0].sessions[0].friction_cost = -0.0001;
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("friction_cost"));

    let mut bad = base.clone();
    bad.traders[0].sessions[0].gross_return = -0.60;
    bad.traders[0].sessions[0].friction_cost = 0.25;
    bad.traders[0].sessions[0].reported_net_return = None;
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("net_2x_stress"));

    let mut bad = base.clone();
    bad.traders[0].sessions[0].reported_net_return = Some(0.99);
    assert!(evaluate_benchmark(&bad)
        .unwrap_err()
        .to_string()
        .contains("inconsistent"));

    // Compounding overflow detected
    let dates = weekday_dates(NaiveDate::from_ymd_opt(2022, 1, 3).unwrap(), 700);
    let overflow = BenchmarkInput {
        benchmark_symbol: "SPY".to_string(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2022-01-01".to_string(),
        source_id: "overflow".to_string(),
        verification_ref: Some("ref".to_string()),
        spy_sessions: dates
            .iter()
            .map(|d| SpySession {
                date: d.clone(),
                total_return: 0.0005,
            })
            .collect(),
        traders: vec![TraderSeriesInput {
            trader_id: "system-short-term-alpha".to_string(),
            sessions: dates
                .iter()
                .map(|d| TraderSession {
                    date: d.clone(),
                    gross_return: 2.0,
                    friction_cost: 0.0001,
                    reported_net_return: None,
                })
                .collect(),
        }],
    };
    assert!(evaluate_benchmark(&overflow)
        .unwrap_err()
        .to_string()
        .contains("overflow"));
}

#[test]
fn rejects_missing_required_fields_and_unknown_json_fields() {
    let missing_friction = r#"{
        "benchmark_symbol": "SPY",
        "benchmark_return_basis": "total_return",
        "evaluation_mode": "predeclared_out_of_sample",
        "predeclared_at": "2026-01-01",
        "source_id": "ledger",
        "verification_ref": "ref-1",
        "spy_sessions": [{"date": "2026-01-05", "total_return": 0.001}],
        "traders": [{"trader_id": "system-short-term-alpha", "sessions": [{"date": "2026-01-05", "gross_return": 0.002}]}]
    }"#;
    assert!(serde_json::from_str::<BenchmarkInput>(missing_friction).is_err());

    let missing_verif_key = r#"{
        "benchmark_symbol": "SPY",
        "benchmark_return_basis": "total_return",
        "evaluation_mode": "predeclared_out_of_sample",
        "predeclared_at": "2026-01-01",
        "source_id": "ledger",
        "spy_sessions": [{"date": "2026-01-05", "total_return": 0.001}],
        "traders": [{"trader_id": "system-short-term-alpha", "sessions": [{"date": "2026-01-05", "gross_return": 0.002, "friction_cost": 0.0001}]}]
    }"#;
    assert!(serde_json::from_str::<BenchmarkInput>(missing_verif_key).is_err());
}

#[test]
fn handle_benchmark_reads_file_and_prints_to_stdout_only() {
    let dir = tempdir().expect("tempdir");
    let input_path = dir.path().join("input.json");
    let input = build_valid_dual_trader_input();
    std::fs::write(&input_path, serde_json::to_string_pretty(&input).unwrap()).unwrap();

    handle_benchmark(BenchmarkArgs {
        input: input_path.clone(),
        json: false,
    })
    .expect("human report succeeds");
    handle_benchmark(BenchmarkArgs {
        input: input_path,
        json: true,
    })
    .expect("json report succeeds");
}

#[test]
fn no_joint_success_from_one_desk_or_negligible_costs() {
    let mut input = build_valid_dual_trader_input();
    input.traders.truncate(1);
    let report = evaluate_benchmark(&input).unwrap();
    assert!(!report.both_system_traders_present);
    assert!(!report.all_traders_conditional_offline_outperformed);
    for point in &mut input.traders[0].sessions {
        point.friction_cost = 1e-13;
        point.reported_net_return = None;
    }
    assert!(!evaluate_benchmark(&input).unwrap().traders[0].eligible_offline);
    for (point, spy) in input.traders[0]
        .sessions
        .iter_mut()
        .zip(&input.spy_sessions)
    {
        point.friction_cost = 0.0001;
        point.gross_return = spy.total_return + 2.0 * point.friction_cost + 1e-15;
    }
    let tied = evaluate_benchmark(&input).unwrap();
    assert!(!tied.traders[0].beats_spy_net_2x_stress);
}

#[test]
fn offline_binary_reports_each_desk_without_auto_promotion() {
    let dir = tempdir().unwrap();
    let file = dir.path().join("returns.json");
    let input = build_valid_dual_trader_input();
    std::fs::write(&file, serde_json::to_vec(&input).unwrap()).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_quant-agent"))
        .arg("benchmark")
        .arg("--input")
        .arg(&file)
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["auto_promotion_allowed"], false);
    assert_eq!(result["traders"][0]["mandate"], "short_term");
    assert_eq!(result["traders"][1]["mandate"], "long_term");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}
