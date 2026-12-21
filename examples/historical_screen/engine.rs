use super::*;
pub(super) type Panel<'a> = BTreeMap<String, Vec<&'a CausalBar>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rule {
    T0,
    T1,
    T2,
    T3,
    L0,
    L1,
    L2,
}
impl Rule {
    fn tactical(self) -> bool {
        matches!(self, Self::T0 | Self::T1 | Self::T2 | Self::T3)
    }
}

// Gross exposure never exceeds equity. For a fractional weight target w, solve
// V_after + fee * sum_i |w_i * V_after - holding_i| = V_before.
pub(super) fn trade(nav: f64, held: &mut [f64], weights: &[f64], fee: f64) -> Result<(f64, f64)> {
    ensure!(
        nav > 0.0 && nav.is_finite() && held.len() == weights.len() && (0.0..1.0).contains(&fee),
        "invalid allocation"
    );
    let invested = weights.iter().sum::<f64>();
    ensure!(
        weights
            .iter()
            .chain(held.iter())
            .all(|v| v.is_finite() && *v >= 0.0)
            && invested <= 1.0 + 1e-12
            && held.iter().sum::<f64>() <= nav * (1.0 + 1e-12),
        "leveraged or negative allocation"
    );
    let notional = |v: f64| {
        held.iter()
            .zip(weights)
            .map(|(h, w)| (v * w - h).abs())
            .sum::<f64>()
    };
    let (mut lo, mut hi) = (0.0, nav);
    for _ in 0..60 {
        let v = (lo + hi) * 0.5;
        if v + fee * notional(v) > nav {
            hi = v;
        } else {
            lo = v;
        }
    }
    let turnover = notional(lo) / nav;
    ensure!(
        (lo + fee * notional(lo) - nav).abs() <= nav * 1e-12,
        "trade cash imbalance"
    );
    for (amount, w) in held.iter_mut().zip(weights) {
        *amount = lo * w;
    }
    Ok((lo * (1.0 - invested).max(0.0), turnover))
}

fn targets(
    rule: Rule,
    spec: &Spec,
    panel: &Panel<'_>,
    today: usize,
    held: &[f64],
    cash: f64,
) -> Option<Vec<f64>> {
    let previous = today - 1;
    if !rule.tactical() {
        if rule == Rule::L2 {
            return Some(
                spec.long_term
                    .universe
                    .iter()
                    .map(|s| spec.long_term.followup_targets[s])
                    .collect(),
            );
        }
        let goal = 1.0 / (held.len() as f64);
        let nav = cash + held.iter().sum::<f64>();
        if rule == Rule::L1
            && held
                .iter()
                .all(|h| (h / nav - goal).abs() <= spec.long_term.band)
        {
            return None;
        }
        return Some(vec![goal; held.len()]);
    }
    let cfg = &spec.short_term;
    let mut w = vec![0.0; held.len()];
    let bench = &panel[&spec.benchmark];
    if rule == Rule::T2 {
        let mean = bench[today - cfg.market_sma..today]
            .iter()
            .map(|b| b.close)
            .sum::<f64>()
            / cfg.market_sma as f64;
        if bench[previous].close < mean {
            return Some(w);
        }
    }
    let strength = |name: &str| {
        panel[name][previous].close / panel[name][previous - cfg.signal_lookback].close
    };
    let hurdle = strength(&spec.benchmark);
    let mut ranked: Vec<_> = cfg
        .universe
        .iter()
        .enumerate()
        .filter(|(_, sym)| rule == Rule::T3 || strength(sym) > hurdle)
        .collect();
    ranked.sort_by(|(_, a), (_, b)| strength(b).total_cmp(&strength(a)).then(a.cmp(b)));
    let mut free = cfg.slots;
    let weight = 1.0 / cfg.slots as f64;
    if matches!(rule, Rule::T1 | Rule::T3) {
        for &(i, _) in ranked.iter().take(cfg.retention_rank) {
            if held[i] > 0.0 && free > 0 {
                w[i] = weight;
                free -= 1;
            }
        }
    }
    for (i, _) in ranked {
        if free == 0 {
            break;
        }
        if w[i] == 0.0 {
            w[i] = weight;
            free -= 1;
        }
    }
    Some(w)
}

pub(super) struct PathResult {
    pub(super) wealth: Vec<f64>,
    pub(super) turnover: f64,
    pub(super) traded_opens: usize,
}
pub(super) fn backtest(
    rule: Rule,
    spec: &Spec,
    panel: &Panel<'_>,
    first: usize,
    fee: f64,
) -> Result<PathResult> {
    let (universe, every) = if rule.tactical() {
        (&spec.short_term.universe, spec.short_term.rebalance_every)
    } else {
        (&spec.long_term.universe, spec.long_term.rebalance_every)
    };
    drive(universe, panel, first, every, 0, fee, |day, held, cash| {
        targets(rule, spec, panel, day, held, cash)
    })
}

/// The initial investment is made at the common first open for every phase.
/// Thereafter phase p reviews only at offsets p modulo the strategy cadence.
pub(super) fn drive(
    universe: &[String],
    panel: &Panel<'_>,
    first: usize,
    every: usize,
    phase: usize,
    fee: f64,
    mut target_at: impl FnMut(usize, &[f64], f64) -> Option<Vec<f64>>,
) -> Result<PathResult> {
    ensure!(
        phase < every && first > 0 && !universe.is_empty(),
        "invalid portfolio schedule"
    );
    let end = panel[&universe[0]].len() - 1;
    let mut cash = 1.0;
    let mut held = vec![0.0; universe.len()];
    let mut out = PathResult {
        wealth: vec![cash],
        turnover: 0.0,
        traded_opens: 0,
    };
    for day in first..=end {
        // Until this point the portfolio is marked only through the prior close.
        let target = if day == end {
            Some(vec![0.0; held.len()])
        } else if day == first || (day - first) % every == phase {
            target_at(day, &held, cash)
        } else {
            None
        };
        for (h, sym) in held.iter_mut().zip(universe) {
            *h *= panel[sym][day].open / panel[sym][day - 1].close;
        }
        let nav = cash + held.iter().sum::<f64>();
        ensure!(nav.is_finite() && nav > 0.0, "invalid marking");
        if let Some(weights) = target {
            let (balance, turnover) = trade(nav, &mut held, &weights, fee)?;
            cash = balance;
            out.turnover += turnover;
            if turnover > 1e-12 {
                out.traded_opens += 1;
            }
        }
        // Assign each opening trade to the following interval. Exit at the last
        // open is the only exception. Never liquidate at rolling window boundaries.
        if day != first {
            out.wealth.push(if day == end { cash } else { nav });
        }
        if day != end {
            for (h, sym) in held.iter_mut().zip(universe) {
                *h *= panel[sym][day].close / panel[sym][day].open;
            }
        }
    }
    Ok(out)
}

pub(super) fn gain(a: f64, b: f64) -> f64 {
    100.0 * (b / a - 1.0)
}
pub(super) fn drawdown(v: &[f64]) -> f64 {
    let mut peak = v[0];
    let mut worst = 0.0_f64;
    for &x in v {
        peak = peak.max(x);
        worst = worst.max(-gain(peak, x));
    }
    worst
}
pub(super) fn segment(v: &[f64], spy: &[f64], i: usize, j: usize) -> Value {
    let ret = gain(v[i], v[j]);
    let bench = gain(spy[i], spy[j]);
    json!({"return_pct":ret,"spy_pct":bench,"excess_pp":ret-bench,"drawdown_pct":drawdown(&v[i..=j]),"spy_drawdown_pct":drawdown(&spy[i..=j])})
}
pub(super) fn score(dates: &[NaiveDate], v: &[f64], spy: &[f64], windows: &[usize]) -> Value {
    let mut rolling = BTreeMap::new();
    for &k in windows.iter().filter(|&&k| k > 0 && k < v.len()) {
        let mut gaps: Vec<_> = (k..v.len())
            .map(|j| (gain(v[j - k], v[j]) - gain(spy[j - k], spy[j]), j))
            .collect();
        gaps.sort_by(|a, b| a.0.total_cmp(&b.0));
        let (loss, j) = gaps[0];
        let wins = gaps.iter().filter(|g| g.0 > 1e-7).count();
        let ties = gaps.iter().filter(|g| g.0.abs() <= 1e-7).count();
        rolling.insert(k,json!({"wins":wins,"ties":ties,"losses":gaps.len()-wins-ties,"total":gaps.len(),"worst_excess_pp":loss,"worst_from":dates[j-k],"worst_to":dates[j]}));
    }
    let j = v.len() - 1;
    json!({"from":dates[0],"to":dates[j],"intervals":j,"full":segment(v,spy,0,j),"rolling":rolling})
}

// This diagnostic reads realized prices. It is never called by targets or backtest.
pub(super) fn bound(spec: &Spec, calendar: &[NaiveDate], first: usize, panel: &Panel<'_>) -> Value {
    let mut reports = Vec::new();
    for (desk, assets, review) in [
        (
            "tactical",
            &spec.short_term.universe,
            spec.short_term.rebalance_every,
        ),
        (
            "ownership",
            &spec.long_term.universe,
            spec.long_term.rebalance_every,
        ),
    ] {
        for width in [1, review] {
            let mut count = 0;
            let mut total = 0;
            let mut witness = Value::Null;
            let mut capped_failures = 0;
            let mut worst = 0.0;
            for j in (first + width..calendar.len()).step_by(width) {
                let i = j - width;
                let realized = |s: &str| gain(panel[s][i].open, panel[s][j].open);
                let spy = realized(&spec.benchmark);
                let best = assets
                    .iter()
                    .filter(|s| **s != spec.benchmark)
                    .map(|s| realized(s))
                    .fold(0.0, f64::max);
                total += 1;
                // At a scheduled tactical rebalance, the one-slot-per-name cap makes
                // even the best attainable fully invested return a capped average.
                if desk == "tactical" && width == review {
                    let mut choices: Vec<_> = assets.iter().map(|s| realized(s).max(0.0)).collect();
                    choices.sort_by(|a, b| b.total_cmp(a));
                    let maximum = choices.iter().take(spec.short_term.slots).sum::<f64>()
                        / spec.short_term.slots as f64;
                    capped_failures += usize::from(spy - maximum > 0.001);
                }
                // Require an unambiguous strict difference despite rounded input prices.
                if spy - best > 0.001 {
                    count += 1;
                    if spy - best > worst {
                        worst = spy - best;
                        let mut returns = BTreeMap::new();
                        for s in assets {
                            returns.insert(s, realized(s));
                        }
                        witness = json!({"from":calendar[i],"to":calendar[j],"spy_pct":spy,"best_non_spy_or_cash_pct":best,"fund_returns_pct":returns});
                    }
                }
            }
            reports.push(json!({"basket":desk,"includes_spy":assets.contains(&spec.benchmark),"sessions":width,"full_blocks":total,"with_target_cap_impossible_at_least":(desk=="tactical" && width==review).then_some(capped_failures),"strict_win_impossible_at_least":count,"example":witness}));
        }
    }
    json!(reports)
}

pub(super) fn diagnostics(path: &[f64], reference: &[f64], width: usize) -> Value {
    let n = path.len() - 1;
    let blocks = (n / width).max(1);
    let wins = (0..blocks)
        .filter(|k| {
            let i = k * n / blocks;
            let j = (k + 1) * n / blocks;
            let diff = (path[j] / path[i]).ln() - (reference[j] / reference[i]).ln();
            diff > quant_agent::benchmark::NET_RETURN_CONSISTENCY_TOL
        })
        .count();
    json!({"wins":wins,"blocks":blocks,"diagnostic_one_sided_p":crate::sign::sign_tail(blocks,wins),
           "lift_pp":gain(path[0],path[n])-gain(reference[0],reference[n])})
}

pub(super) fn screen(
    spec: &Spec,
    calendar: &[NaiveDate],
    first: usize,
    panel: &Panel<'_>,
) -> Result<Value> {
    let dates = &calendar[first..];
    let spy: Vec<_> = panel[&spec.benchmark][first..]
        .iter()
        .map(|b| b.open)
        .collect();
    let n = spy.len() - 1;
    let later = dates
        .binary_search(&spec.later_segment)
        .ok()
        .context("later window missing")?;
    let years = (dates[n] - dates[0]).num_days() as f64 / 365.2425;
    let mut rows = Vec::new();
    let prefix: Panel<'_> = panel
        .iter()
        .map(|(k, b)| (k.clone(), b[..=first + later].to_vec()))
        .collect();
    for cost in spec.cost_bps_per_side {
        let mut controls: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        for rule in [
            Rule::T0,
            Rule::T1,
            Rule::T2,
            Rule::T3,
            Rule::L0,
            Rule::L1,
            Rule::L2,
        ] {
            let path = backtest(rule, spec, panel, first, f64::from(cost) / 10000.0)?;
            let truncated = backtest(rule, spec, &prefix, first, f64::from(cost) / 10000.0)?;
            // Ignore only the forced liquidation of the shortened run.
            ensure!(
                path.wealth[..later] == truncated.wealth[..later],
                "future data changed earlier wealth"
            );
            let v = &path.wealth;
            let mut row = score(dates, v, &spy, &spec.rolling_sessions);
            row["rule"] = json!(format!("{rule:?}"));
            row["prefix_intervals_checked"] = json!(later - 1);
            let width = if rule.tactical() {
                spec.short_term.rebalance_every
            } else {
                21
            };
            row["vs_spy"] = diagnostics(v, &spy, width);
            let control = match rule {
                Rule::T1 | Rule::T2 => Some("T0"),
                Rule::T3 => Some("T1"),
                Rule::L1 | Rule::L2 => Some("L0"),
                _ => None,
            };
            if let Some(base) = control {
                row["control"] = json!(base);
                row["vs_control"] = diagnostics(v, &controls[base], width);
            }
            if matches!(rule, Rule::T0 | Rule::T1 | Rule::L0) {
                controls.insert(format!("{rule:?}"), v.clone());
            }
            row["bps_per_side"] = json!(cost);
            row["traded_opens"] = json!(path.traded_opens);
            row["annual_traded_notional_nav"] = json!(path.turnover / years);
            row["cagr_pct"] = json!(gain(1.0, (v[n] / v[0]).powf(1.0 / years)));
            row["spy_cagr_pct"] = json!(gain(1.0, (spy[n] / spy[0]).powf(1.0 / years)));
            row["later"] = segment(v, &spy, later, n);
            let mut start = 0;
            let mut annual = Vec::new();
            for i in 1..=n {
                if i == n || dates[i].year() != dates[start].year() {
                    let mut yr = segment(v, &spy, start, i);
                    yr["from"] = json!(dates[start]);
                    yr["to"] = json!(dates[i]);
                    annual.push(yr);
                    start = i;
                }
            }
            row["annual"] = json!(annual);
            rows.push(row);
        }
    }
    Ok(json!(rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_investment_and_sales_pay_both_sides_exactly() {
        let fee = 0.002;
        let mut assets = [0.0, 0.0];
        let (cash, turn) = trade(1.0, &mut assets, &[0.5, 0.5], fee).unwrap();
        assert_eq!(cash, 0.0);
        assert!((turn - 1.0 / (1.0 + fee)).abs() < 1e-12);
        let (final_cash, _) = trade(turn, &mut assets, &[0.0, 0.0], fee).unwrap();
        assert!((final_cash - (1.0 - fee) / (1.0 + fee)).abs() < 1e-12);
        assert!(trade(1.0, &mut assets, &[0.51, 0.51], fee).is_err());
    }
    #[test]
    fn moving_between_assets_costs_both_a_sale_and_a_purchase() {
        let mut held = [1.0, 0.0];
        let rate = 0.001;
        let (cash, turnover) = trade(1.0, &mut held, &[0.0, 1.0], rate).unwrap();
        assert_eq!(cash, 0.0);
        assert!((held[1] - (1.0 - rate) / (1.0 + rate)).abs() < 1e-12);
        assert!((turnover - 1.0 - held[1]).abs() < 1e-12);
        let (_, no_trade) = trade(held[1], &mut held, &[0.0, 1.0], rate).unwrap();
        assert!(no_trade < 1e-12);
    }
    #[test]
    fn flat_cash_ties_are_not_wins_and_every_endpoint_counts() {
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        let dates = [
            start,
            start.succ_opt().unwrap(),
            start.succ_opt().unwrap().succ_opt().unwrap(),
        ];
        let s = score(&dates, &[1.0, 1.0, 1.0], &[1.0, 1.0, 1.1], &[1, 2]);
        assert_eq!(s["rolling"]["1"]["ties"], 1);
        assert_eq!(s["rolling"]["1"]["losses"], 1);
        assert_eq!(s["rolling"]["2"]["wins"], 0);
    }
}
