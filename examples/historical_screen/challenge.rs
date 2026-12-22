//! Second, explicitly retrospective screen. This is not a strategy registry.
mod audit;
use super::engine::{self, diagnostics, drawdown, gain, score, segment, Panel, PathResult, Rule};
use super::*;
use quant_agent::benchmark::NET_RETURN_CONSISTENCY_TOL;

const RAW: &str = include_str!("../../docs/historical-challenge.json");
const TIE_PP: f64 = NET_RETURN_CONSISTENCY_TOL * 100.0;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    classification: String,
    tactical: Rotation,
    ownership: BTreeMap<String, BTreeMap<String, f64>>,
    attribution_sleeve: String,
    subperiod_opens: [NaiveDate; 4],
    extra_cost_bps_per_side: u32,
    activity_windows: Vec<usize>,
    earlier_trials: u32,
    new_trials: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotation {
    core: Vec<String>,
    pairs: Vec<[String; 2]>,
    passive: Vec<String>,
    buffer_rank: usize,
    slow_sessions: usize,
    trend_sessions: usize,
    fast_sessions: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Candidate {
    T4,
    T5,
    T6,
    L3,
    L4,
    PassiveFive,
    PassiveEight,
}
use Candidate::*;
const TRIALS: [Candidate; 5] = [T4, T5, T6, L3, L4];

fn choose_leg(fast: f64, slow: f64, held_first: bool) -> bool {
    if fast > 0.0 && slow > 0.0 {
        true
    } else if fast < 0.0 && slow < 0.0 {
        false
    } else {
        held_first
    }
}

fn leaders(scores: &[f64], holdings: &[f64], slots: usize, buffer: usize) -> Vec<f64> {
    let mut order: Vec<_> = (0..scores.len()).collect();
    // Indices are in symbol order. Equal signals have a deterministic secondary key.
    order.sort_by(|a, b| scores[*b].total_cmp(&scores[*a]).then(a.cmp(b)));
    let mut selected = vec![false; scores.len()];
    let mut room = slots;
    for &i in order.iter().take(buffer) {
        if room > 0 && holdings[i] > 0.0 {
            selected[i] = true;
            room -= 1;
        }
    }
    for i in order {
        if room == 0 {
            break;
        }
        if !selected[i] {
            selected[i] = true;
            room -= 1;
        }
    }
    selected
        .into_iter()
        .map(|s| if s { 1.0 / slots as f64 } else { 0.0 })
        .collect()
}

impl Plan {
    pub(super) fn load() -> Result<Self> {
        let p: Self = serde_json::from_str(RAW)?;
        let t = &p.tactical;
        ensure!(
            p.new_trials as usize == TRIALS.len()
                && p.subperiod_opens.windows(2).all(|w| w[0] < w[1]),
            "invalid family or endpoints"
        );
        ensure!(
            t.fast_sessions > 0 && t.slow_sessions > t.fast_sessions && t.trend_sessions > 0,
            "invalid lookback"
        );
        let pool = t.pool();
        ensure!(
            pool.len() == t.core.len() + 2 * t.pairs.len()
                && t.buffer_rank <= pool.len()
                && t.buffer_rank >= t.passive.len(),
            "invalid candidate universe"
        );
        ensure!(
            t.passive.iter().collect::<BTreeSet<_>>().len() == t.passive.len()
                && t.passive.iter().all(|s| pool.contains(s)),
            "unknown or repeated control fund"
        );
        ensure!(
            pool.contains(&p.attribution_sleeve),
            "missing attribution sleeve"
        );
        for id in ["L3", "L4"] {
            let w = p.ownership.get(id).context("missing portfolio")?;
            ensure!(
                w.values().all(|v| *v > 0.0 && v.is_finite())
                    && (w.values().sum::<f64>() - 1.0).abs() < 1e-12,
                "invalid weights"
            );
        }
        Ok(p)
    }
    pub(super) fn symbols(&self) -> BTreeSet<String> {
        self.tactical
            .pool()
            .into_iter()
            .chain(self.ownership.values().flat_map(|w| w.keys().cloned()))
            .collect()
    }
    pub(super) fn warmup(&self) -> usize {
        self.tactical
            .trend_sessions
            .max(self.tactical.slow_sessions + 1)
            + 1
    }
    fn universe(&self, candidate: Candidate) -> Vec<String> {
        match candidate {
            T4 | PassiveFive => self.tactical.passive.clone(),
            T5 | T6 | PassiveEight => self.tactical.pool().into_iter().collect(),
            L3 | L4 => self.ownership[&format!("{candidate:?}")]
                .keys()
                .cloned()
                .collect(),
        }
    }
    fn weights(
        &self,
        candidate: Candidate,
        names: &[String],
        bars: &Panel<'_>,
        cut: usize,
        held: &[f64],
    ) -> Vec<f64> {
        let t = &self.tactical;
        let slots = t.passive.len();
        let momentum =
            |sym: &str, period: usize| bars[sym][cut].close / bars[sym][cut - period].close;
        let slot = 1.0 / slots as f64;
        match candidate {
            PassiveFive | PassiveEight => vec![1.0 / names.len() as f64; names.len()],
            L3 | L4 => {
                let fixed = &self.ownership[&format!("{candidate:?}")];
                names.iter().map(|s| fixed[s]).collect()
            }
            T4 => names
                .iter()
                .map(|sym| {
                    let window = &bars[sym][cut + 1 - t.trend_sessions..=cut];
                    let average =
                        window.iter().map(|b| b.close).sum::<f64>() / t.trend_sessions as f64;
                    if bars[sym][cut].close > average {
                        slot
                    } else {
                        0.0
                    }
                })
                .collect(),
            T5 => {
                let scores: Vec<_> = names.iter().map(|s| momentum(s, t.slow_sessions)).collect();
                leaders(&scores, held, slots, t.buffer_rank)
            }
            T6 => {
                let mut w = vec![0.0; names.len()];
                // The paired universe was validated and sorted before allocating.
                let index = |s: &String| names.binary_search(s).expect("validated pair");
                for core in &t.core {
                    w[index(core)] = slot;
                }
                for [a, b] in &t.pairs {
                    let edge = |k| momentum(a, k) - momentum(b, k);
                    let pick = choose_leg(
                        edge(t.fast_sessions),
                        edge(t.slow_sessions),
                        held[index(a)] > 0.0,
                    );
                    w[index(if pick { a } else { b })] = slot;
                }
                w
            }
        }
    }

    pub(super) fn evaluate(
        &self,
        spec: &Spec,
        calendar: &[NaiveDate],
        first: usize,
        panel: &Panel<'_>,
    ) -> Result<Value> {
        let dates = &calendar[first..];
        let n = dates.len() - 1;
        ensure!(
            first >= self.warmup()
                && self.subperiod_opens[0] == dates[0]
                && self.subperiod_opens[3] == dates[n],
            "challenge dates differ"
        );
        ensure!(
            self.tactical.passive.len() == spec.short_term.slots
                && self.tactical.core.len() + self.tactical.pairs.len() == spec.short_term.slots,
            "incorrect slot count"
        );
        let splits: Vec<_> = self
            .subperiod_opens
            .iter()
            .map(|d| {
                dates
                    .binary_search(d)
                    .ok()
                    .context("missing subperiod open")
            })
            .collect::<Result<_>>()?;
        let spy: Vec<_> = panel[&spec.benchmark][first..]
            .iter()
            .map(|b| b.open)
            .collect();
        let years = (dates[n] - dates[0]).num_days() as f64 / 365.2425;
        let spy_gain = gain(spy[0], spy[n]);
        let mut substitute = panel.clone();
        substitute.insert(
            self.attribution_sleeve.clone(),
            panel[&spec.benchmark].clone(),
        );
        let prefix: Panel<'_> = panel
            .iter()
            .map(|(s, b)| (s.clone(), b[..=first + splits[2]].to_vec()))
            .collect();
        let mut rows = Vec::new();
        let mut benchmarks = Vec::new();
        for bps in spec
            .cost_bps_per_side
            .into_iter()
            .chain([self.extra_cost_bps_per_side])
        {
            let fee = f64::from(bps) / 10000.0;
            let run = |c: Candidate,
                       prices: &Panel<'_>,
                       phase: usize,
                       lag: usize|
             -> Result<PathResult> {
                let every = c.cadence(spec);
                let names = self.universe(c);
                engine::drive(&names, prices, first, every, phase, fee, |d, h, _| {
                    Some(self.weights(c, &names, prices, d - 1 - lag, h))
                })
            };
            let phases = |c: Candidate, v: &[f64]| -> Result<Vec<f64>> {
                let mut excess = vec![gain(1.0, v[n]) - spy_gain];
                for offset in 1..c.cadence(spec) {
                    let shifted = run(c, panel, offset, 0)?;
                    excess.push(gain(1.0, shifted.wealth[n]) - spy_gain);
                }
                Ok(excess)
            };
            let five = run(PassiveFive, panel, 0, 0)?;
            let eight = run(PassiveEight, panel, 0, 0)?;
            let tactical = engine::backtest(Rule::T3, spec, panel, first, fee)?;
            let ownership = engine::backtest(Rule::L2, spec, panel, first, fee)?;
            for (id, control, passive) in [
                ("passive_five", &five, Some(PassiveFive)),
                ("passive_eight", &eight, Some(PassiveEight)),
                ("T3", &tactical, None),
                ("L2", &ownership, None),
            ] {
                let v = &control.wealth;
                let mut info = score(dates, v, &spy, &self.activity_windows);
                info["id"] = json!(id);
                info["bps_per_side"] = json!(bps);
                info["cagr_pct"] = json!(gain(1.0, v[n].powf(1.0 / years)));
                info["segments"] = periods(v, &spy, dates, &splits);
                if let Some(c) = passive {
                    info["fresh_start"] = audit::verify(self, c, spec, panel, first, fee, v)?;
                    info["vs_spy"] = diagnostics(v, &spy, 21);
                    let removed = run(c, &substitute, 0, 0)?;
                    info["substitute"] = segment(&removed.wealth, &spy, 0, n);
                    let phases = phases(c, v)?;
                    info["phase_excess_pp"] = json!(phases);
                }
                benchmarks.push(info);
            }
            for c in TRIALS {
                let path = run(c, panel, 0, 0)?;
                let v = &path.wealth;
                let truncated = run(c, &prefix, 0, 0)?;
                ensure!(
                    v[..splits[2]] == truncated.wealth[..splits[2]],
                    "future input changed an earlier observation"
                );
                let control = if c.ownership() {
                    &ownership.wealth
                } else {
                    &tactical.wealth
                };
                let width = if c.ownership() {
                    21
                } else {
                    spec.short_term.rebalance_every
                };
                let mut row = score(dates, v, &spy, &self.activity_windows);
                row["rule"] = json!(format!("{c:?}"));
                row["fresh_start"] = audit::verify(self, c, spec, panel, first, fee, v)?;
                row["bps_per_side"] = json!(bps);
                row["prefix_intervals_verified"] = json!(splits[2] - 1);
                row["control"] = json!(if c.ownership() { "L2" } else { "T3" });
                row["vs_control"] = diagnostics(v, control, width);
                row["vs_spy"] = diagnostics(v, &spy, width);
                row["drawdown_not_worse_than_control"] =
                    json!(drawdown(v) <= drawdown(control) + TIE_PP);
                row["drawdown_not_worse_than_spy"] = json!(drawdown(v) <= drawdown(&spy) + TIE_PP);
                if !c.ownership() {
                    let passive = if c == T4 { &five.wealth } else { &eight.wealth };
                    row["vs_passive_five"] = diagnostics(v, &five.wealth, width);
                    row["vs_same_universe_passive"] = diagnostics(v, passive, width);
                }
                row["annual_turnover_nav"] = json!(path.turnover / years);
                row["cagr_pct"] = json!(gain(1.0, v[n].powf(1.0 / years)));
                row["spy_cagr_pct"] = json!(gain(1.0, (spy[n] / spy[0]).powf(1.0 / years)));
                let removed = run(c, &substitute, 0, 0)?;
                row["substitute"] = segment(&removed.wealth, &spy, 0, n);
                row["vs_substitution_pp"] = json!(gain(1.0, v[n]) - gain(1.0, removed.wealth[n]));
                let late = run(c, panel, 0, 1)?;
                row["extra_lag"] = segment(&late.wealth, &spy, 0, n);
                let phase_excess = phases(c, v)?;
                row["phase_wins"] = json!(phase_excess.iter().filter(|e| **e > TIE_PP).count());
                row["phase_excess_pp"] = json!(phase_excess);
                row["segments"] = periods(v, &spy, dates, &splits);
                let annual: Vec<_> = (0..=n)
                    .filter(|&i| i == 0 || i == n || dates[i].year() != dates[i - 1].year())
                    .collect();
                row["annual"] = periods(v, &spy, dates, &annual);
                rows.push(row);
            }
        }
        let statuses: Vec<_> = TRIALS
            .into_iter()
            .map(|c| {
                let name = format!("{c:?}");
                let (full, segments) = classify(&rows, &name, spec.cost_bps_per_side);
                json!({"rule":name, "full_sample_both_costs":full,
                "all_three_segments_both_costs":segments})
            })
            .collect();
        Ok(
            json!({"classification":self.classification,"protocol_sha256":hex::encode(Sha256::digest(RAW)),
          "trials_to_date":self.earlier_trials+self.new_trials,"controls":benchmarks,"outcomes":statuses,"runs":rows,"eligible_for_promotion":false}),
        )
    }
}

// Return-only labels. Never turn a better raw backtest into a promotion decision.
fn classify(rows: &[Value], name: &str, costs: [u32; 2]) -> (bool, bool) {
    let beats = |s: &Value| {
        s["excess_pp"].as_f64().is_some_and(|v| v > TIE_PP)
            && s["return_pct"].as_f64().is_some_and(|v| v > TIE_PP)
    };
    if costs[0] == costs[1] {
        return (false, false);
    }
    let mut segments = true;
    for bps in costs {
        let mut matches = rows
            .iter()
            .filter(|r| r["rule"] == name && r["bps_per_side"] == bps);
        let Some(row) = matches.next() else {
            return (false, false);
        };
        if matches.next().is_some() || !beats(&row["full"]) {
            return (false, false);
        }
        segments &= row["segments"]
            .as_array()
            .is_some_and(|v| v.len() == 3 && v.iter().all(beats));
    }
    (true, segments)
}

impl Rotation {
    fn pool(&self) -> BTreeSet<String> {
        self.core
            .iter()
            .chain(self.pairs.iter().flatten())
            .cloned()
            .collect()
    }
}
impl Candidate {
    fn ownership(self) -> bool {
        matches!(self, L3 | L4)
    }
    fn cadence(self, spec: &Spec) -> usize {
        if self.ownership() {
            spec.long_term.rebalance_every
        } else {
            spec.short_term.rebalance_every
        }
    }
}
fn periods(v: &[f64], spy: &[f64], dates: &[NaiveDate], indices: &[usize]) -> Value {
    Value::Array(
        indices
            .windows(2)
            .map(|pair| {
                let (i, j) = (pair[0], pair[1]);
                let mut stats = segment(v, spy, i, j);
                stats["from"] = json!(dates[i]);
                stats["to"] = json!(dates[j]);
                stats
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn return_label_requires_both_costs_and_never_hides_a_losing_segment() {
        let positive = json!({"excess_pp":1.0,"return_pct":2.0});
        let mut rows = [10, 20, 50].map(|bps| {
            json!({"rule":"L4","bps_per_side":bps,"full":positive,
           "segments":[positive,positive,positive]})
        });
        assert_eq!(classify(&rows, "L4", [10, 20]), (true, true));
        rows[1]["segments"][1]["excess_pp"] = json!(0.0);
        assert_eq!(classify(&rows, "L4", [10, 20]), (true, false));
        rows[1]["full"]["return_pct"] = json!(-0.1);
        assert_eq!(classify(&rows, "L4", [10, 20]), (false, false));
        assert_eq!(classify(&rows[0..1], "L4", [10, 20]), (false, false));
    }
    #[test]
    fn paired_switch_requires_strict_agreement() {
        for fast in [-1., 0., 1.] {
            for slow in [-1., 0., 1.] {
                for first in [false, true] {
                    let expected = match (fast, slow) {
                        (1., 1.) => true,
                        (-1., -1.) => false,
                        _ => first,
                    };
                    assert_eq!(choose_leg(fast, slow, first), expected);
                }
            }
        }
    }
    #[test]
    fn turnover_buffer_keeps_rank_six_but_not_seven() {
        let w = leaders(
            &[8., 7., 6., 5., 4., 3., 2., 1.],
            &[0., 0., 0., 0., 0., 1., 1., 0.],
            5,
            6,
        );
        assert_eq!(w, vec![0.2, 0.2, 0.2, 0.2, 0., 0.2, 0., 0.]);
        assert_eq!(leaders(&[1., 1., 1.], &[0.; 3], 2, 2), vec![0.5, 0.5, 0.]);
    }
    #[test]
    fn portfolios_close_at_unit_weight_and_use_registered_caps() {
        let plan = Plan::load().unwrap();
        assert_eq!(plan.warmup(), 201);
        assert_eq!(plan.tactical.pool().len(), 8);
        assert_eq!(plan.tactical.passive.len(), 5);
        for portfolio in plan.ownership.values() {
            assert!(portfolio.values().all(|x| *x <= 0.30));
            assert!((portfolio.values().sum::<f64>() - 1.0).abs() < 1e-12);
        }
    }
}
