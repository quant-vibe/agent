use super::*;
use chrono::{DateTime, Duration, TimeZone, Utc};
use chrono_tz::America::New_York;
use quant_agent::templates::get_bundled_template;

#[derive(Deserialize)]
struct Agent {
    agent_id: String,
    execution_env: String,
    benchmark_symbol: String,
    active_template_slug: String,
    active_template_version: String,
    provenance_tier: String,
}
#[derive(Deserialize)]
struct Snapshot {
    as_of_utc: DateTime<Utc>,
    equity_nav: f64,
    net_cash_flow_usd: f64,
    accounting_consistent: bool,
    net_funded_capital_usd: f64,
    benchmark_price: Option<f64>,
}
#[derive(Deserialize)]
struct Run {
    template_version: String,
}
#[derive(Deserialize)]
struct Fill {
    price_plausibility_status: String,
    template_version_sha256: String,
}
#[derive(Deserialize)]
struct Export {
    agent: Agent,
    equity_curve: Vec<Snapshot>,
    #[serde(alias = "runs")]
    recent_runs: Vec<Run>,
    #[serde(alias = "fills")]
    recent_fills: Vec<Fill>,
    total_fills_count: usize,
}

fn mark_lag(observed: DateTime<Utc>, close: DateTime<Utc>, tolerance: i64) -> Option<i64> {
    let lag = observed - close;
    (lag >= Duration::zero() && lag <= Duration::minutes(tolerance)).then(|| lag.num_seconds())
}

fn mark(series: &[Snapshot], day: NaiveDate, tolerance: i64) -> Result<Option<(&Snapshot, i64)>> {
    // The frozen December study contains regular sessions only, no half days.
    let close = New_York
        .from_local_datetime(&day.and_hms_opt(16, 0, 0).context("invalid close")?)
        .single()
        .context("ambiguous close")?
        .with_timezone(&Utc);
    let index = series.partition_point(|p| p.as_of_utc < close);
    let Some(point) = series.get(index) else {
        return Ok(None);
    };
    let Some(seconds) = mark_lag(point.as_of_utc, close, tolerance) else {
        return Ok(None);
    };
    ensure!(
        point.accounting_consistent && point.equity_nav.is_finite() && point.equity_nav > 0.0,
        "invalid endpoint at {day}"
    );
    Ok(Some((point, seconds)))
}

pub(super) fn analyze(
    dir: &Path,
    spec: &Spec,
    spy: &BTreeMap<NaiveDate, CausalBar>,
) -> Result<Value> {
    let p = &spec.paper;
    let mut agents = Vec::new();
    let mut audit = Vec::new();
    for id in ["ag_short-term-alpha", "ag_long-term-player"] {
        let data = std::fs::read(dir.join(format!("{id}-full.json")))?;
        let s: Export = serde_json::from_slice(&data)?;
        let a = &s.agent;
        let slug = format!("system-{}", id.trim_start_matches("ag_"));
        ensure!(
            a.agent_id == id
                && a.execution_env == "paper"
                && a.provenance_tier == "system_reference"
                && a.active_template_slug == slug
                && a.benchmark_symbol == spec.benchmark,
            "wrong paper agent or benchmark"
        );
        ensure!(
            s.equity_curve
                .windows(2)
                .all(|w| w[0].as_of_utc < w[1].as_of_utc),
            "unordered marks"
        );
        let first = s.equity_curve.first().context("empty curve")?;
        ensure!(
            s.equity_curve.iter().all(|x| x.net_cash_flow_usd == 0.0
                && x.net_funded_capital_usd == first.net_funded_capital_usd),
            "nonzero funding flow: cannot compare unadjusted NAV"
        );
        let versions: BTreeSet<_> = s.recent_runs.iter().map(|r| &r.template_version).collect();
        let fingerprints: BTreeSet<_> = s
            .recent_fills
            .iter()
            .map(|f| &f.template_version_sha256)
            .collect();
        audit.push(json!({"id":id,"agent_version":a.active_template_version,"last_run_versions":versions,
            "local_version":get_bundled_template(&slug).context("missing template")?.version,
            "snapshots":s.equity_curve.len(),"bad_snapshots":s.equity_curve.iter().filter(|x|!x.accounting_consistent).count(),
            "fill_count":s.total_fills_count,"fill_records":s.recent_fills.len(),"distinct_fill_versions":fingerprints.len(),
            "verified_fill_count":s.recent_fills.iter().filter(|x|x.price_plausibility_status=="verified").count(),
            "export_sha256":hex::encode(Sha256::digest(&data))}));
        agents.push(s);
    }
    let mut dates = Vec::new();
    let mut benchmark = Vec::new();
    let mut nav = [Vec::new(), Vec::new()];
    let mut observations = Vec::new();
    let mut omitted = Vec::new();
    let mut gap = false;
    // This published window is ten regular sessions, excluding the two weekends.
    ensure!(
        spy.range(p.first_date..=p.last_date).count() == p.expected_sessions,
        "incomplete paper trading calendar"
    );
    ensure!(
        spy.contains_key(&p.first_date) && spy.contains_key(&p.last_date),
        "incomplete SPY endpoints"
    );
    for (&day, bar) in spy.range(p.first_date..=p.last_date) {
        let points = [
            mark(&agents[0].equity_curve, day, p.close_tolerance_minutes)?,
            mark(&agents[1].equity_curve, day, p.close_tolerance_minutes)?,
        ];
        let [Some((short, ls)), Some((long, ll))] = points else {
            gap |= !dates.is_empty();
            omitted.push(day);
            continue;
        };
        ensure!(!gap, "gap inside paper series, do not bridge {day}");
        for m in [short, long] {
            if let Some(price) = m.benchmark_price {
                ensure!(
                    (price - bar.close).abs() < 0.001,
                    "SPY close mismatch at {day}: paper {price} vs archive {}",
                    bar.close
                );
            }
        }
        dates.push(day);
        benchmark.push(bar.close);
        nav[0].push(short.equity_nav);
        nav[1].push(long.equity_nav);
        let last = dates.len() - 1;
        let mut obs = json!({"date":day,"short_lag_seconds":ls,"long_lag_seconds":ll});
        if last > 0 {
            for (name, s) in [("short", &nav[0]), ("long", &nav[1]), ("spy", &benchmark)] {
                obs[name] = json!(100.0 * (s[last] / s[last - 1] - 1.0));
            }
        }
        observations.push(obs);
    }
    ensure!(dates.len() >= 2, "insufficient jointly observed marks");
    Ok(
        json!({"scope":"earlier paper portfolios; descriptive only", "quality":audit,"unmatched":omitted,"daily_pct":observations,
        "tactical":super::engine::score(&dates,&nav[0],&benchmark,&spec.rolling_sessions),
        "ownership":super::engine::score(&dates,&nav[1],&benchmark,&spec.rolling_sessions)}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_preclose_or_late_marks() {
        let t = DateTime::parse_from_rfc3339("2026-12-07T21:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let limit = serde_json::from_str::<Spec>(SPEC)
            .unwrap()
            .paper
            .close_tolerance_minutes;
        assert_eq!(mark_lag(t, t, limit), Some(0));
        assert_eq!(mark_lag(t - Duration::nanoseconds(1), t, limit), None);
        let last = t + Duration::minutes(limit);
        assert_eq!(mark_lag(last, t, limit), Some(60 * limit));
        assert_eq!(mark_lag(last + Duration::nanoseconds(1), t, limit), None);
    }
}
