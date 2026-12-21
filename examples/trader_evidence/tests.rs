use super::*;
use chrono::{Datelike, Duration, NaiveDate, Weekday};
use quant_agent::benchmark::{
    BenchmarkInput, BenchmarkReturnBasis, EvaluationMode, SpySession, TraderSeriesInput,
    TraderSession,
};

// Dimensionless, closed-form test vectors for the arithmetic. Never performance evidence.
pub(super) fn calculation(desk: Mandate, count: usize) -> Study {
    let first = NaiveDate::from_ymd_opt(2020, 1, 2).unwrap();
    let dates: Vec<_> = (0..)
        .map(|i| first + Duration::days(i))
        .filter(|d| !matches!(d.weekday(), Weekday::Sat | Weekday::Sun))
        .take(count)
        .collect();
    let arm = |return_rate, label: &str| BenchmarkInput {
        benchmark_symbol: "SPY".into(),
        benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
        evaluation_mode: EvaluationMode::PredeclaredOutOfSample,
        predeclared_at: "2019-12-01".into(),
        source_id: label.into(),
        verification_ref: Some(format!("math-{label}")),
        spy_sessions: dates
            .iter()
            .map(|d| SpySession {
                date: d.to_string(),
                total_return: 0.0005,
            })
            .collect(),
        traders: vec![TraderSeriesInput {
            trader_id: desk.canonical_slug().into(),
            sessions: dates
                .iter()
                .map(|d| TraderSession {
                    date: d.to_string(),
                    gross_return: return_rate,
                    friction_cost: 0.0001,
                    reported_net_return: None,
                })
                .collect(),
        }],
    };
    Study {
        before_source: "a".repeat(64),
        after_source: "b".repeat(64),
        registration_ref: "arithmetic".into(),
        cost_model_ref: "fixed".into(),
        first_session: first,
        last_session: *dates.last().unwrap(),
        attempted_variants: 1,
        news: vec![],
        vetoes: vec![],
        before: arm(0.001, "old"),
        after: arm(0.002, "new"),
    }
}

pub(super) fn cutoff() -> NaiveDate {
    NaiveDate::from_ymd_opt(2022, 1, 1).unwrap()
}

#[test]
fn equal_window_exact_lift_and_multiple_comparisons() {
    for (desk, n) in [(Mandate::ShortTerm, 63), (Mandate::LongTerm, 252)] {
        let mut s = calculation(desk, n);
        let r = s.evaluate(desk, cutoff()).unwrap();
        assert!(r.blockers.is_empty(), "{:?}", r.blockers);
        let lift = 100.0 * (1.0019_f64.powi(n as i32) - 1.0009_f64.powi(n as i32));
        assert!((r.comparisons[0].lift_percentage_points - lift).abs() < 1e-9);
        for c in &r.comparisons {
            assert_eq!((c.blocks, c.block_wins), (12, 12));
            assert!((c.one_sided_p - 1.0 / 4096.0).abs() < 1e-15);
        }
        s.attempted_variants = 26;
        assert!(!s.evaluate(desk, cutoff()).unwrap().blockers.is_empty());
    }
}

#[test]
fn no_credit_for_ties_or_for_only_beating_passive() {
    let mut s = calculation(Mandate::ShortTerm, 63);
    s.after.traders[0]
        .sessions
        .clone_from(&s.before.traders[0].sessions);
    let r = s.evaluate(Mandate::ShortTerm, cutoff()).unwrap();
    assert_eq!(r.comparisons[0].block_wins, 0);
    assert_eq!(r.comparisons[0].one_sided_p, 1.0);
    assert!(r.after.beats_spy_net_1x && !r.blockers.is_empty());
}

#[test]
fn a_final_loss_cannot_disappear_into_an_incomplete_block() {
    let mut s = calculation(Mandate::ShortTerm, 63);
    s.after.traders[0].sessions[62].gross_return = -0.13;
    let r = s.evaluate(Mandate::ShortTerm, cutoff()).unwrap();
    assert_eq!(r.comparisons[0].block_wins, 11);
    assert!(r.comparisons[0].one_sided_p < r.critical_p);
    assert!(r.comparisons[0].lift_percentage_points < 0.0);
    assert!(r.blockers.iter().any(|b| b.contains("drawdown")));
}

#[test]
fn normal_cost_win_cannot_offset_stressed_underperformance() {
    let mut s = calculation(Mandate::ShortTerm, 63);
    for p in &mut s.after.traders[0].sessions {
        p.friction_cost = 0.0007;
    }
    let r = s.evaluate(Mandate::ShortTerm, cutoff()).unwrap();
    assert!(r.after.beats_spy_net_2x_stress);
    assert!(
        r.comparisons[0].lift_percentage_points > 0.0
            && r.comparisons[2].lift_percentage_points < 0.0
    );
    assert!(!r.blockers.is_empty());
}

#[test]
fn no_holdout_claim_from_reused_unverified_or_short_records() {
    let desk = Mandate::LongTerm;
    let mut s = calculation(desk, 63);
    assert!(!s.evaluate(desk, cutoff()).unwrap().blockers.is_empty());
    s = calculation(desk, 252);
    s.before.evaluation_mode = EvaluationMode::Retrospective;
    s.after.evaluation_mode = EvaluationMode::Retrospective;
    assert!(!s.evaluate(desk, cutoff()).unwrap().blockers.is_empty());
    s = calculation(desk, 252);
    s.before.verification_ref = None;
    assert!(!s.evaluate(desk, cutoff()).unwrap().blockers.is_empty());
    s = calculation(desk, 252);
    s.registration_ref.clear();
    assert!(!s.evaluate(desk, cutoff()).unwrap().blockers.is_empty());
}

#[test]
fn reject_unmatched_benchmark_horizon_dates_and_trial_count() {
    let desk = Mandate::ShortTerm;
    let mut s = calculation(desk, 63);
    assert!(s.evaluate(Mandate::LongTerm, cutoff()).is_err());
    assert!(s.evaluate(desk, s.last_session).is_err());
    s.after.spy_sessions[2].total_return = 0.1;
    assert!(s.evaluate(desk, cutoff()).is_err());
    s = calculation(desk, 63);
    s.attempted_variants = 0;
    assert!(s.evaluate(desk, cutoff()).is_err());
    s = calculation(desk, 63);
    s.first_session += Duration::days(1);
    assert!(s.evaluate(desk, cutoff()).is_err());
    s = calculation(desk, 63);
    s.before_source.clone_from(&s.after_source);
    assert!(s.evaluate(desk, cutoff()).is_err());
    s = calculation(desk, 63);
    s.before.traders[0].sessions.pop();
    assert!(s.evaluate(desk, cutoff()).is_err());
}

#[test]
fn news_must_precede_decision_and_opportunity_cost_is_two_sided() {
    use attribution::{News, Veto};
    let mut s = calculation(Mandate::ShortTerm, 63);
    let no_attribution = s.evaluate(Mandate::ShortTerm, cutoff()).unwrap();
    s.news.push(News {
        source_ref: "evidence-01".into(),
        available_at: "2020-01-02T13:00:00Z".parse().unwrap(),
        decided_at: "2020-01-02T21:00:00Z".parse().unwrap(),
        rule: "require confirmation".into(),
    });
    for (id, outcome) in [("a", -4.0), ("b", 7.0), ("c", 0.0)] {
        s.vetoes.push(Veto {
            observation_id: id.into(),
            decision_session: s.first_session,
            exit_session: s.last_session,
            incumbent_net_bp: outcome,
        });
    }
    let r = s.evaluate(Mandate::ShortTerm, cutoff()).unwrap();
    assert_eq!(r.attribution.news_observations, 1);
    assert_eq!(r.attribution.veto_count, 3);
    assert_eq!(
        (
            r.attribution.avoided_losses_bp,
            r.attribution.missed_gains_bp
        ),
        (4.0, 7.0)
    );
    assert_eq!(r.after, no_attribution.after);
    s.vetoes[2].observation_id = "a".into();
    assert!(s.evaluate(Mandate::ShortTerm, cutoff()).is_err());
    s.vetoes.pop();
    s.vetoes[0].exit_session = s.last_session + Duration::days(1);
    assert!(s.evaluate(Mandate::ShortTerm, cutoff()).is_err());
    s.vetoes.clear();
    s.news[0].available_at = s.news[0].decided_at;
    assert!(s.evaluate(Mandate::ShortTerm, cutoff()).is_err());
    s.news[0].available_at += Duration::seconds(1);
    assert!(s.evaluate(Mandate::ShortTerm, cutoff()).is_err());
}

#[test]
fn an_unproven_row_must_not_claim_an_investment_return() {
    let rows: Vec<Row> =
        serde_json::from_slice(include_bytes!("../../docs/studies/ledger.json")).unwrap();
    for r in rows {
        r.validate().unwrap();
        let md = r.markdown(None);
        assert!(md.contains("Unproven") && md.contains("gain not measured"));
        let measured = calculation(r.mandate, 252)
            .evaluate(r.mandate, cutoff())
            .unwrap();
        let table = r.markdown(Some(&measured));
        assert!(
            table.contains("Conditional pass")
                && table.contains("2× vs SPY")
                && table.contains("drawdown")
        );
    }
}

#[test]
fn approval_cannot_overrule_missing_evidence_or_survive_changes() {
    let mut gate = Ledger {
        markdown: String::new(),
        approval_digest: "reviewed-bundle".into(),
        qualified: false,
    };
    assert!(gate.release(Some("reviewed-bundle")).is_err());
    gate.qualified = true;
    assert!(gate.release(None).is_err());
    assert!(gate.release(Some("earlier-bundle")).is_err());
    gate.release(Some("reviewed-bundle")).unwrap();
}
