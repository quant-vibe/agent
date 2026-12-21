//! Comparative research only. No broker, model or execution dependencies.
use anyhow::{ensure, Result};
use chrono::NaiveDate;
use quant_agent::benchmark::{
    evaluate_benchmark, BenchmarkInput, BenchmarkVerdict, TraderBenchmarkReport,
    NET_RETURN_CONSISTENCY_TOL,
};
use quant_agent::mandate::Mandate;
use serde::{Deserialize, Serialize};

const FAMILY_ALPHA: f64 = 0.05;
// Two desks, two comparisons, two friction scenarios. Include every variant tried.
const TESTS_PER_VARIANT: f64 = 8.0;
const MIN_BLOCKS: usize = 12;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Study {
    pub before_source: String,
    pub after_source: String,
    pub registration_ref: String,
    pub cost_model_ref: String,
    pub first_session: NaiveDate,
    pub last_session: NaiveDate,
    pub attempted_variants: u32,
    pub news: Vec<crate::attribution::News>,
    pub vetoes: Vec<crate::attribution::Veto>,
    pub before: BenchmarkInput,
    pub after: BenchmarkInput,
}

#[derive(Debug, Serialize)]
pub struct Comparison {
    pub costs: u8,
    pub against: &'static str,
    pub lift_percentage_points: f64,
    pub block_wins: usize,
    pub blocks: usize,
    pub one_sided_p: f64,
}

#[derive(Debug, Serialize)]
pub struct ResultRow {
    pub before: TraderBenchmarkReport,
    pub after: TraderBenchmarkReport,
    pub comparisons: Vec<Comparison>,
    pub attribution: crate::attribution::Attribution,
    pub critical_p: f64,
    pub blockers: Vec<String>,
}

// P[Binomial(n, 1/2) >= wins]. Sum the smaller tail in log space. No random
// resampling, normal approximation or factorials. A tie is not a win.
fn sign_tail(n: usize, wins: usize) -> f64 {
    if wins == 0 {
        return 1.0;
    }
    let complement = wins <= n / 2;
    let last = if complement { wins - 1 } else { n - wins };
    let mut log_mass = -(n as f64) * std::f64::consts::LN_2;
    let mut tail = log_mass.exp();
    for k in 1..=last {
        log_mass += ((n - k + 1) as f64 / k as f64).ln();
        tail += log_mass.exp();
    }
    if complement { 1.0 - tail } else { tail }.clamp(0.0, 1.0)
}

fn single(input: &BenchmarkInput, desk: Mandate) -> Result<TraderBenchmarkReport> {
    ensure!(input.traders.len() == 1, "supply one desk per arm");
    let mut report = evaluate_benchmark(input)?;
    let row = report.traders.remove(0);
    ensure!(row.mandate == desk, "trader horizon mismatch");
    Ok(row)
}

impl Study {
    pub fn evaluate(&self, desk: Mandate, today: NaiveDate) -> Result<ResultRow> {
        ensure!(self.attempted_variants > 0, "missing trial count");
        ensure!(
            self.first_session <= self.last_session && self.last_session < today,
            "invalid or unfinished measurement window"
        );
        ensure!(
            !self.cost_model_ref.trim().is_empty(),
            "missing common cost model"
        );
        ensure!(
            crate::is_hex(&self.before_source, 64)
                && crate::is_hex(&self.after_source, 64)
                && self.before_source != self.after_source,
            "invalid or identical code revisions"
        );
        ensure!(
            self.before.spy_sessions == self.after.spy_sessions,
            "both arms must use the identical SPY dates and total returns"
        );
        ensure!(
            self.before.predeclared_at == self.after.predeclared_at
                && self.before.evaluation_mode == self.after.evaluation_mode,
            "registration mismatch"
        );
        let before = single(&self.before, desk)?;
        let after = single(&self.after, desk)?;
        ensure!(
            after.start_date == self.first_session.to_string()
                && after.end_date == self.last_session.to_string(),
            "window differs from registered dates"
        );

        let attribution =
            crate::attribution::audit(&self.news, &self.vetoes, &self.before.spy_sessions)?;
        let critical_p = FAMILY_ALPHA / (TESTS_PER_VARIANT * f64::from(self.attempted_variants));
        let mut blockers = Vec::new();
        if self.registration_ref.trim().is_empty() {
            blockers.push("missing independent registration reference".into());
        }
        if !before.eligible_offline || !after.eligible_offline {
            blockers.push("both arms require eligible predeclared evidence".into());
        }
        if after.verdict != BenchmarkVerdict::ConditionalOfflineOutperformed {
            blockers.push("candidate did not clear the SPY cost and drawdown screen".into());
        }
        if after.net_max_drawdown_pct > before.net_max_drawdown_pct
            || after.stress_2x_max_drawdown_pct > before.stress_2x_max_drawdown_pct
        {
            blockers.push("candidate worsened drawdown versus incumbent".into());
        }
        let width = match desk {
            Mandate::ShortTerm => 5,
            Mandate::LongTerm => 21,
        };
        let n = after.sample_count;
        // Distribute the remainder deterministically between complete blocks, never
        // dropping end-of-period returns. Short research windows cannot qualify.
        let blocks = (n / width).max(1);
        if blocks < MIN_BLOCKS {
            blockers.push("insufficient non-overlapping blocks".into());
        }
        let mut comparisons = Vec::new();
        let incumbent = &self.before.traders[0].sessions;
        let candidate = &self.after.traders[0].sessions;
        for costs in [1_u8, 2] {
            let c = f64::from(costs);
            let (old, new) = if costs == 1 {
                (
                    before.net_compounded_return_pct,
                    after.net_compounded_return_pct,
                )
            } else {
                (
                    before.stress_2x_compounded_return_pct,
                    after.stress_2x_compounded_return_pct,
                )
            };
            if new <= NET_RETURN_CONSISTENCY_TOL * 100.0 {
                blockers.push(format!("{costs}x: no positive absolute net return"));
            }
            for (against, reference) in
                [("incumbent", old), ("SPY", after.spy_compounded_return_pct)]
            {
                let lift = new - reference;
                ensure!(lift.is_finite(), "non-finite compounded difference");
                let mut wins = 0;
                for b in 0..blocks {
                    let mut excess = 0.0;
                    for i in (b * n / blocks)..((b + 1) * n / blocks) {
                        let r = candidate[i].gross_return - c * candidate[i].friction_cost;
                        let base = if against == "incumbent" {
                            incumbent[i].gross_return - c * incumbent[i].friction_cost
                        } else {
                            self.after.spy_sessions[i].total_return
                        };
                        excess += r.ln_1p() - base.ln_1p();
                    }
                    ensure!(excess.is_finite(), "invalid block return");
                    wins += usize::from(excess > NET_RETURN_CONSISTENCY_TOL);
                }
                let p = sign_tail(blocks, wins);
                if lift <= NET_RETURN_CONSISTENCY_TOL * 100.0 || p > critical_p {
                    blockers.push(format!(
                        "{costs}x vs {against}: insufficient compounded or block evidence"
                    ));
                }
                comparisons.push(Comparison {
                    costs,
                    against,
                    lift_percentage_points: lift,
                    block_wins: wins,
                    blocks,
                    one_sided_p: p,
                });
            }
        }
        Ok(ResultRow {
            before,
            after,
            comparisons,
            attribution,
            critical_p,
            blockers,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_probabilities_match_enumeration_including_extremes() {
        for n in 1..=12 {
            let total = 1_u32 << n;
            for wins in 0..=n {
                let count = (0..total)
                    .filter(|x| x.count_ones() as usize >= wins)
                    .count();
                let expected = count as f64 / f64::from(total);
                assert!((sign_tail(n, wins) - expected).abs() < 1e-13);
            }
        }
        // 12 blocks, 11 winning: (12 + 1) / 4096. A second attempt changes the hurdle.
        let p = sign_tail(12, 11);
        assert!(p < FAMILY_ALPHA / TESTS_PER_VARIANT);
        assert!(p > FAMILY_ALPHA / (2.0 * TESTS_PER_VARIANT));
        assert!((sign_tail(2000, 1001) - 0.4910804944).abs() < 1e-8);
    }
}
