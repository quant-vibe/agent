//! Validation only. Independently reconcile the daily mark engine at each
//! scheduled open, then test investing fresh capital at alternate start dates.
use super::*;

struct Check<'a> {
    plan: &'a Plan,
    rule: Candidate,
    names: Vec<String>,
    cadence: usize,
    fee: f64,
}

impl Check<'_> {
    // Direct return factors on the scheduled opens only. No share ledger, signal
    // function, inherited positions, or prior gain from the first date.
    fn fixed_mix(&self, panel: &Panel<'_>, start: usize, end: usize) -> Result<f64> {
        let n = self.names.len();
        let weights = vec![1.0 / n as f64; n];
        let mut holdings = vec![0.0; n];
        let mut capital = 1.0;
        for day in (start..end).step_by(self.cadence) {
            let (cash, _) = engine::trade(capital, &mut holdings, &weights, self.fee)?;
            let next = (day + self.cadence).min(end);
            for (name, h) in self.names.iter().zip(&mut holdings) {
                *h *= panel[name][next].open / panel[name][day].open;
            }
            capital = cash + holdings.iter().sum::<f64>();
        }
        let (liquidated, _) = engine::trade(capital, &mut holdings, &vec![0.0; n], self.fee)?;
        Ok(liquidated)
    }

    // Unlike the production calculation in this example, directly own shares
    // between rebalance dates and solve post-cost wealth by contraction. The
    // same signal is used: the only state consulted is membership (shares > 0).
    fn replay(
        &self,
        prices: &Panel<'_>,
        start: usize,
        end: usize,
        main: Option<&[f64]>,
    ) -> Result<f64> {
        ensure!(
            start < end && self.cadence > 0,
            "empty verification horizon"
        );
        let mut shares = vec![0.0; self.names.len()];
        let mut cash = 1.0;
        let mut day = start;
        loop {
            let held: Vec<_> = self
                .names
                .iter()
                .zip(&shares)
                .map(|(s, q)| q * prices[s][day].open)
                .collect();
            let exposure = held.iter().sum::<f64>();
            let before = cash + exposure;
            ensure!(before.is_finite() && before > 0.0, "audit marking error");
            let liquidated = before - self.fee * exposure;
            if let Some(series) = main {
                let mark = if day == end { liquidated } else { before };
                ensure!(
                    (series[day - start] - mark).abs() <= 1e-10 * mark,
                    "independent share reconciliation failed at index {day}"
                );
            }
            if day == end {
                return Ok(liquidated);
            }
            let weights = self
                .plan
                .weights(self.rule, &self.names, prices, day - 1, &shares);
            let net = rebalance(&mut cash, &held, &weights, self.fee)?;
            for i in 0..shares.len() {
                shares[i] = weights[i] * net / prices[&self.names[i]][day].open;
            }
            day = (day + self.cadence).min(end);
        }
    }
}

pub(super) fn verify(
    plan: &Plan,
    rule: Candidate,
    spec: &Spec,
    panel: &Panel<'_>,
    first: usize,
    fee: f64,
    main: &[f64],
) -> Result<Value> {
    let check = Check {
        plan,
        rule,
        names: plan.universe(rule),
        cadence: rule.cadence(spec),
        fee,
    };
    let spy = &panel[&spec.benchmark];
    let end = spy.len() - 1;
    ensure!(main.len() == end - first + 1, "unmatched audit calendar");
    check.replay(panel, first, end, Some(main))?;
    let mut table = BTreeMap::new();
    for &length in &plan.activity_windows {
        if (length >= 252) != matches!(rule, L3 | L4 | PassiveFive | PassiveEight) {
            continue;
        }
        ensure!(
            length > 0 && length <= end - first,
            "incomplete rolling window"
        );
        let mut results = Vec::with_capacity(end - first + 1 - length);
        // Post-screen replication: publish every fresh investment, not just the
        // fraction that beat the index. Recompute with the other cost solver.
        let replicate = rule == PassiveFive && Some(&length) == plan.activity_windows.iter().max();
        let mut receipt = Vec::new();
        for start in first..=end - length {
            let stop = start + length;
            let wealth = check.replay(panel, start, stop, None)?;
            let edge = gain(1.0, wealth) - gain(spy[start].open, spy[stop].open);
            if replicate {
                let reproduced = check.fixed_mix(panel, start, stop)?;
                ensure!(
                    (wealth - reproduced).abs() <= 1e-10 * wealth,
                    "restart accounting disagreement on {}",
                    spy[start].date
                );
                receipt.push(json!({"from":spy[start].date,"to":spy[stop].date,
                    "portfolio_pct":gain(1.0,wealth),"spy_pct":gain(spy[start].open,spy[stop].open),"excess_pp":edge}));
            }
            results.push((edge, start, wealth));
        }
        let (worst, i, _) = *results
            .iter()
            .min_by(|a, b| a.0.total_cmp(&b.0))
            .context("no windows")?;
        let wins = results.iter().filter(|x| x.0 > TIE_PP).count();
        let ties = results.iter().filter(|x| x.0.abs() <= TIE_PP).count();
        let negative = results.iter().filter(|x| x.2 < 1.0).count();
        table.insert(length,json!({"total":results.len(),"wins":wins,"ties":ties,"losses":results.len()-wins-ties,
            "negative_absolute_returns":negative,"worst_excess_pp":worst,"worst_from":spy[i].date,"worst_to":spy[i+length].date}));
        if replicate {
            table.get_mut(&length).context("missing horizon")?["receipts"] = json!(receipt);
        }
    }
    Ok(json!(table))
}

// Update the cash balance with signed share flows, not the already marked NAV.
fn rebalance(cash: &mut f64, held: &[f64], weights: &[f64], fee: f64) -> Result<f64> {
    let before = *cash + held.iter().sum::<f64>();
    let mut net = before;
    for _ in 0..12 {
        let traded: f64 = weights
            .iter()
            .zip(held)
            .map(|(w, h)| (w * net - h).abs())
            .sum();
        net = before - fee * traded;
    }
    for (w, h) in weights.iter().zip(held) {
        let change = w * net - h;
        *cash -= change + fee * change.abs();
    }
    let residual = *cash + net * weights.iter().sum::<f64>() - net;
    ensure!(
        *cash >= -1e-12 * before && residual.abs() <= 1e-12 * before,
        "unbalanced audit cash"
    );
    *cash = cash.max(0.0);
    Ok(net)
}

#[test]
fn rebalancing_does_not_credit_existing_shares_twice() {
    let mut cash = 0.2;
    let net = rebalance(&mut cash, &[0.8], &[0.8], 0.002).unwrap();
    assert!((cash - 0.2).abs() < 1e-12 && (net - 1.0).abs() < 1e-12);
    let exit = rebalance(&mut cash, &[0.8], &[0.0], 0.002).unwrap();
    assert!((exit - 0.9984).abs() < 1e-12 && (cash - exit).abs() < 1e-12);
    let mut fully_invested = 0.0;
    let rotated = rebalance(&mut fully_invested, &[1.0, 0.0], &[0.0, 1.0], 0.002).unwrap();
    assert!(fully_invested.abs() < 1e-12 && (rotated - 0.998 / 1.002).abs() < 1e-12);
}
