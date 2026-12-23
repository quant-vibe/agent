//! Public system paper diagnostics only. Never score a live or experimental account here.
use super::{
    metrics::{
        find_contiguous_runs, summarize, summarize_contiguous_range, summarize_desk_metrics,
        RunSpan,
    },
    snapshot::{self, RawBundle, MAX_HISTORY_DAYS},
};
use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use quant_agent::{
    benchmark::{
        LONG_TERM_MIN_CALENDAR_DAYS, LONG_TERM_MIN_SESSIONS, SHORT_TERM_MIN_CALENDAR_DAYS,
        SHORT_TERM_MIN_SESSIONS,
    },
    config::DEFAULT_BENCHMARK_SYMBOL,
    permission::{is_xnys_trading_day, xnys_early_close_time_et},
    replay::parse_ohlcv_bars,
    templates::get_bundled_template,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

pub const DESKS: [&str; 2] = ["short-term-alpha", "long-term-player"];
pub const DEFAULT_HISTORY_DAYS: u32 = 45;
const MARK_MINUTES: i64 = 65;
const BENCHMARK_PRICE_DIFF_TOL: f64 = 0.01;
const SUMMARY_WINDOWS: [usize; 5] = [1, 5, 21, 63, 252];

pub struct CollectOptions<'a> {
    pub history_days: u32,
    pub api_base_url: Option<&'a str>,
    pub save_snapshot_dir: Option<&'a Path>,
}

pub fn close(d: NaiveDate) -> DateTime<Utc> {
    let time = xnys_early_close_time_et(d).unwrap_or(NaiveTime::from_hms_opt(16, 0, 0).unwrap());
    New_York
        .from_local_datetime(&d.and_time(time))
        .single()
        .unwrap()
        .with_timezone(&Utc)
}

pub fn sessions(start: NaiveDate, end: NaiveDate) -> Vec<NaiveDate> {
    start
        .iter_days()
        .take_while(|d| *d <= end)
        .filter(|d| is_xnys_trading_day(*d))
        .collect()
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
struct Point {
    as_of_utc: DateTime<Utc>,
    equity_nav: f64,
    net_cash_flow_usd: f64,
    net_funded_capital_usd: f64,
    accounting_consistent: bool,
    #[serde(default)]
    benchmark_price: Option<f64>,
}

#[derive(Deserialize)]
struct Fill {
    #[serde(default)]
    price_plausibility_status: Option<String>,
    #[serde(default)]
    template_version_sha256: Option<String>,
}

#[derive(Deserialize)]
struct Export {
    agent: Value,
    equity_curve: Vec<Point>,
    #[serde(default, alias = "runs", deserialize_with = "deserialize_null_default")]
    recent_runs: Vec<Value>,
    #[serde(
        default,
        alias = "fills",
        deserialize_with = "deserialize_null_default"
    )]
    recent_fills: Vec<Fill>,
    #[serde(default)]
    total_fills_count: Option<usize>,
}

#[derive(Default)]
struct DeskMarkAudit {
    matched_marks: usize,
    gap_sessions: usize,
    max_lag_seconds: Option<i64>,
    benchmark_price_compared_marks: usize,
    benchmark_price_mismatches: usize,
    max_benchmark_price_diff: Option<f64>,
}

fn canonical_f64_bits(x: f64) -> u64 {
    if x == 0.0 {
        0.0_f64.to_bits()
    } else {
        x.to_bits()
    }
}

fn validate(s: &Export, desk: &str, now: DateTime<Utc>) -> Result<()> {
    let a = &s.agent;
    ensure!(
        a["agent_id"] == format!("ag_{desk}")
            && a["active_template_slug"] == format!("system-{desk}")
            && a["execution_env"] == "paper"
            && a["benchmark_symbol"] == DEFAULT_BENCHMARK_SYMBOL
            && a["provenance_tier"] == "system_reference",
        "paper identity mismatch"
    );
    ensure!(
        !s.equity_curve.is_empty()
            && s.equity_curve
                .windows(2)
                .all(|w| w[0].as_of_utc < w[1].as_of_utc)
            && s.equity_curve.last().unwrap().as_of_utc <= now
            && s.equity_curve.iter().all(|p| p.equity_nav.is_finite()
                && p.net_cash_flow_usd.is_finite()
                && p.net_funded_capital_usd.is_finite()
                && p.benchmark_price.is_none_or(f64::is_finite)),
        "empty, unordered, non-finite or future curve"
    );
    Ok(())
}

fn usage(s: &Export) -> Value {
    let mut versions = BTreeSet::new();
    let mut known = 0;
    let mut tokens = 0u128;
    for row in &s.recent_runs {
        if let Some(version) = row["template_version"].as_str() {
            if !version.trim().is_empty() {
                versions.insert(version);
            }
        }
        if let (Some(a), Some(b)) = (row["input_tokens"].as_u64(), row["output_tokens"].as_u64()) {
            if a > 0 && b > 0 {
                tokens += u128::from(a) + u128::from(b);
                known += 1;
            }
        }
    }
    json!({
        "recent_runs": s.recent_runs.len(),
        "runs_with_both_token_counts": known,
        "known_tokens_in_sample": (known > 0).then_some(tokens),
        "run_versions": versions,
        "profile_version": s.agent["active_template_version"],
    })
}

fn desk_quality(s: &Export, desk: &str, marks: &DeskMarkAudit) -> Value {
    let slug = format!("system-{desk}");
    let local_version = get_bundled_template(&slug).map(|t| t.version);
    let profile_version = s.agent["active_template_version"].as_str();
    let run_versions: BTreeSet<&str> = s
        .recent_runs
        .iter()
        .filter_map(|r| r["template_version"].as_str())
        .filter(|v| !v.trim().is_empty())
        .collect();
    let mixed_run_versions = run_versions.len() > 1;
    let profile_matches_local_bundle = match (profile_version, local_version.as_deref()) {
        (Some(pv), Some(lv)) => pv == lv,
        _ => false,
    };
    let recent_runs_match_local_bundle = match local_version.as_deref() {
        Some(lv) if !run_versions.is_empty() => run_versions.iter().all(|v| *v == lv),
        _ => false,
    };
    let accounting_inconsistent_snapshots = s
        .equity_curve
        .iter()
        .filter(|p| !p.accounting_consistent)
        .count();
    let nonzero_cash_flow_snapshots = s
        .equity_curve
        .iter()
        .filter(|p| p.net_cash_flow_usd != 0.0)
        .count();
    let distinct_funded_capital_levels = s
        .equity_curve
        .iter()
        .map(|p| canonical_f64_bits(p.net_funded_capital_usd))
        .collect::<BTreeSet<_>>()
        .len();
    let mut fill_plausibility: BTreeMap<String, usize> = BTreeMap::new();
    let mut fill_hashes: BTreeSet<&str> = BTreeSet::new();
    let mut non_verified_fills = 0usize;
    for f in &s.recent_fills {
        let status = f
            .price_plausibility_status
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("unknown");
        *fill_plausibility.entry(status.to_owned()).or_insert(0) += 1;
        if status != "verified" {
            non_verified_fills += 1;
        }
        if let Some(hash) = f
            .template_version_sha256
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            fill_hashes.insert(hash);
        }
    }
    let total_fills = s
        .total_fills_count
        .or_else(|| s.agent["total_fills"].as_u64().map(|n| n as usize))
        .unwrap_or(s.recent_fills.len());
    json!({
        "desk": desk,
        "agent_id": s.agent["agent_id"],
        "active_template_slug": s.agent["active_template_slug"],
        "active_template_version": s.agent["active_template_version"],
        "active_template_sha256": s.agent["active_template_sha256"],
        "local_bundled_version": local_version,
        "profile_matches_local_bundle": profile_matches_local_bundle,
        "recent_runs_match_local_bundle": recent_runs_match_local_bundle,
        "recent_run_versions": run_versions,
        "mixed_run_versions": mixed_run_versions,
        "snapshots_total": s.equity_curve.len(),
        "accounting_inconsistent_snapshots": accounting_inconsistent_snapshots,
        "nonzero_cash_flow_snapshots": nonzero_cash_flow_snapshots,
        "distinct_funded_capital_levels": distinct_funded_capital_levels,
        "total_fills_count": total_fills,
        "recent_fills_inspected": s.recent_fills.len(),
        "non_verified_fills_in_sample": non_verified_fills,
        "fill_plausibility": fill_plausibility,
        "distinct_fill_template_hashes": fill_hashes.len(),
        "last_telemetry_at_utc": s.agent["last_telemetry_at_utc"],
        "matched_marks": marks.matched_marks,
        "gap_sessions": marks.gap_sessions,
        "max_mark_lag_seconds": marks.max_lag_seconds,
        "benchmark_price_compared_marks": marks.benchmark_price_compared_marks,
        "benchmark_price_mismatches": marks.benchmark_price_mismatches,
        "max_benchmark_price_diff": marks.max_benchmark_price_diff,
    })
}

fn mark(curve: &[Point], day: NaiveDate) -> Result<(&Point, i64)> {
    let at = close(day);
    let p = curve
        .get(curve.partition_point(|p| p.as_of_utc < at))
        .context("missing close")?;
    ensure!(
        p.as_of_utc.with_timezone(&New_York).date_naive() == day,
        "missing close"
    );
    let lag = p.as_of_utc - at;
    ensure!(lag <= Duration::minutes(MARK_MINUTES), "late close");
    ensure!(
        p.equity_nav.is_finite()
            && p.equity_nav > 0.0
            && p.net_funded_capital_usd.is_finite()
            && p.net_funded_capital_usd > 0.0
            && p.accounting_consistent,
        "invalid accounting"
    );
    Ok((p, lag.num_seconds()))
}

fn interval(curve: &[Point], start: DateTime<Utc>, end: DateTime<Utc>) -> Result<f64> {
    let lo = curve.partition_point(|p| p.as_of_utc < start);
    let hi = curve.partition_point(|p| p.as_of_utc <= end);
    let chunk = &curve[lo..hi];
    ensure!(chunk.len() >= 2, "missing interval endpoints");
    ensure!(
        chunk
            .iter()
            .all(|p| p.equity_nav.is_finite() && p.equity_nav > 0.0),
        "invalid nav"
    );
    ensure!(
        chunk.iter().all(|p| p.net_cash_flow_usd == 0.0
            && p.net_funded_capital_usd == chunk[0].net_funded_capital_usd),
        "funding change"
    );
    let ret = chunk.last().unwrap().equity_nav / chunk[0].equity_nav - 1.0;
    ensure!(ret.is_finite() && ret > -1.0, "return out of bounds");
    Ok(ret)
}

fn spy_prices(doc: &Value) -> Result<BTreeMap<NaiveDate, f64>> {
    let series = &doc["series"];
    ensure!(
        series["symbol"] == DEFAULT_BENCHMARK_SYMBOL
            && series["provenance"]["priceBasis"] == "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        "unverified benchmark basis"
    );
    let bars = parse_ohlcv_bars(doc, None);
    ensure!(
        !bars.is_empty() && bars.len() == series["bars"].as_array().context("missing SPY")?.len(),
        "incomplete SPY series"
    );
    let mut out = BTreeMap::new();
    for b in bars {
        let day = b.date.parse()?;
        ensure!(
            is_xnys_trading_day(day)
                && b.low.is_finite()
                && b.high.is_finite()
                && b.open.is_finite()
                && b.close.is_finite()
                && b.low > 0.0
                && b.close > 0.0
                && b.low <= b.open.min(b.close) + 0.0002
                && b.high + 0.0002 >= b.open.max(b.close)
                && out.insert(day, b.close).is_none(),
            "invalid SPY bar"
        );
    }
    Ok(out)
}

fn single_desk_start_date(agent: &Export, ny_today: NaiveDate, history_days: u32) -> NaiveDate {
    if history_days > 0 {
        return ny_today - Duration::days(i64::from(history_days));
    }
    let earliest_cap = ny_today - Duration::days(i64::from(MAX_HISTORY_DAYS));
    let earliest_curve = agent
        .equity_curve
        .first()
        .map(|p| p.as_of_utc.with_timezone(&New_York).date_naive())
        .unwrap_or(ny_today - Duration::days(i64::from(DEFAULT_HISTORY_DAYS)));
    earliest_curve.max(earliest_cap)
}

fn joint_history_start_date(
    agents: &[Export; 2],
    ny_today: NaiveDate,
    history_days: u32,
) -> NaiveDate {
    if history_days > 0 {
        return ny_today - Duration::days(i64::from(history_days));
    }
    let s0 = single_desk_start_date(&agents[0], ny_today, 0);
    let s1 = single_desk_start_date(&agents[1], ny_today, 0);
    // Joint overlap starts when BOTH desks have observations so staggered launches do not create false pre-launch gaps.
    s0.max(s1)
}

struct IndependentDeskSummary {
    desk: &'static str,
    longest_intervals: usize,
    longest_calendar_span_days: i64,
    report: Value,
}

fn evaluate_single_desk_independent(
    agent: &Export,
    desk: &'static str,
    prices: &BTreeMap<NaiveDate, f64>,
    now: DateTime<Utc>,
    history_days: u32,
) -> Result<IndependentDeskSummary> {
    let date = now.with_timezone(&New_York).date_naive();
    let start = single_desk_start_date(agent, date, history_days);
    let mut days = sessions(start, date);
    days.retain(|d| close(*d) + Duration::minutes(MARK_MINUTES) <= now);

    struct Entry {
        session: NaiveDate,
        pair: Option<(f64, f64)>,
    }
    let mut entries = Vec::with_capacity(days.len());
    let mut previous: Option<(DateTime<Utc>, f64)> = None;
    for d in days {
        let mark_res = mark(&agent.equity_curve, d);
        let spy_px = prices.get(&d).copied();
        let mut pair = None;
        if let (Ok((p, _)), Some(px)) = (mark_res, spy_px) {
            if let Some((prior_ts, base_px)) = previous {
                let spy_ret = px / base_px - 1.0;
                ensure!(
                    spy_ret.is_finite() && spy_ret > -1.0,
                    "invalid SPY return at {d}"
                );
                if let Ok(desk_ret) = interval(&agent.equity_curve, prior_ts, p.as_of_utc) {
                    pair = Some((desk_ret, spy_ret));
                }
            }
            previous = Some((p.as_of_utc, px));
        } else {
            previous = None;
        }
        entries.push(Entry { session: d, pair });
    }

    let matched_intervals = entries.iter().filter(|e| e.pair.is_some()).count();
    let latest_matched = entries.last().is_some_and(|e| e.pair.is_some());
    let (tail_span, longest_span) = find_contiguous_runs(&entries, |e| e.pair.is_some());

    let build_span = |span: Option<RunSpan>| -> Option<(usize, i64, Value)> {
        let (s, e) = span?;
        if s == 0 || s > e {
            return None;
        }
        let anchor = entries[s - 1].session;
        let first_ret = entries[s].session;
        let last_ret = entries[e].session;
        let span_days = (last_ret - first_ret).num_days();
        let dates: Vec<NaiveDate> = entries[s..=e].iter().map(|x| x.session).collect();
        let desk_rets: Vec<f64> = entries[s..=e]
            .iter()
            .filter_map(|x| x.pair.map(|p| p.0))
            .collect();
        let spy_rets: Vec<f64> = entries[s..=e]
            .iter()
            .filter_map(|x| x.pair.map(|p| p.1))
            .collect();
        let metrics = summarize_desk_metrics(desk, &dates, &desk_rets, &spy_rets)?;
        Some((
            dates.len(),
            span_days,
            json!({
                "anchor_session": anchor,
                "start_session": first_ret,
                "end_session": last_ret,
                "intervals": dates.len(),
                "calendar_span_days": span_days,
                "metrics": metrics,
            }),
        ))
    };

    let tail_obj = build_span(tail_span).map(|(_, _, v)| v);
    let (longest_intervals, longest_calendar_span_days, longest_obj) =
        match build_span(longest_span) {
            Some((n, d, v)) => (n, d, Some(v)),
            None => (0, 0, None),
        };

    let report = json!({
        "desk": desk,
        "matched_intervals": matched_intervals,
        "latest_matched": latest_matched,
        "contiguous_tail": tail_obj,
        "longest_contiguous": longest_obj,
    });
    Ok(IndependentDeskSummary {
        desk,
        longest_intervals,
        longest_calendar_span_days,
        report,
    })
}

fn analyze(
    agents: &[Export; 2],
    prices: &BTreeMap<NaiveDate, f64>,
    bundle: &RawBundle,
) -> Result<Value> {
    let now = bundle.now;
    let history_days = bundle.effective_history_days;
    let date = now.with_timezone(&New_York).date_naive();
    let start = joint_history_start_date(agents, date, history_days);
    let mut days = sessions(start, date);
    days.retain(|d| close(*d) + Duration::minutes(MARK_MINUTES) <= now);
    ensure!(!days.is_empty(), "no sessions");

    let spy_shorter_than_window = prices
        .keys()
        .next()
        .is_none_or(|earliest_spy| *earliest_spy > days[0]);

    let mut rows = Vec::new();
    let mut previous = None;
    let mut mark_audits = [DeskMarkAudit::default(), DeskMarkAudit::default()];
    for d in days {
        let mut row = json!({"session": d});
        let mut times = [close(d); 2];
        let mut complete = true;
        let spy_px = prices.get(&d).copied();
        for (i, agent) in agents.iter().enumerate() {
            row[DESKS[i]] = match mark(&agent.equity_curve, d) {
                Ok((p, lag_secs)) => {
                    times[i] = p.as_of_utc;
                    mark_audits[i].matched_marks += 1;
                    mark_audits[i].max_lag_seconds = Some(
                        mark_audits[i]
                            .max_lag_seconds
                            .map_or(lag_secs, |cur| cur.max(lag_secs)),
                    );
                    let mut bench_diff = None;
                    if let (Some(bp), Some(px)) = (p.benchmark_price, spy_px) {
                        mark_audits[i].benchmark_price_compared_marks += 1;
                        if bp.is_finite() && bp > 0.0 {
                            let diff = (bp - px).abs();
                            bench_diff = Some(diff);
                            mark_audits[i].max_benchmark_price_diff = Some(
                                mark_audits[i]
                                    .max_benchmark_price_diff
                                    .map_or(diff, |cur| cur.max(diff)),
                            );
                            if diff > BENCHMARK_PRICE_DIFF_TOL {
                                mark_audits[i].benchmark_price_mismatches += 1;
                            }
                        } else {
                            mark_audits[i].benchmark_price_mismatches += 1;
                        }
                    }
                    json!({
                        "time": p.as_of_utc,
                        "nav": p.equity_nav,
                        "funding": p.net_funded_capital_usd,
                        "lag_seconds": lag_secs,
                        "benchmark_price_diff": bench_diff,
                    })
                }
                Err(e) => {
                    complete = false;
                    mark_audits[i].gap_sessions += 1;
                    json!({"gap": e.to_string()})
                }
            };
        }
        row["spy_close"] = json!(spy_px);
        if let Some(px) = spy_px.filter(|_| complete) {
            if let Some((prior, base)) = previous {
                let prior: [DateTime<Utc>; 2] = prior;
                let base: f64 = base;
                let spy_ret = px / base - 1.0;
                ensure!(
                    spy_ret.is_finite() && spy_ret > -1.0,
                    "invalid SPY return at {d}"
                );
                let a = interval(&agents[0].equity_curve, prior[0], times[0]);
                let b = interval(&agents[1].equity_curve, prior[1], times[1]);
                match (a, b) {
                    (Ok(x), Ok(y)) => {
                        row["returns"] = json!([x, y, spy_ret]);
                    }
                    (Err(ea), Err(eb)) => {
                        row["gap"] = json!(format!("{}: {ea}; {}: {eb}", DESKS[0], DESKS[1]));
                    }
                    (Err(ea), Ok(_)) => {
                        row["gap"] = json!(format!("{}: {ea}", DESKS[0]));
                    }
                    (Ok(_), Err(eb)) => {
                        row["gap"] = json!(format!("{}: {eb}", DESKS[1]));
                    }
                }
            }
            previous = Some((times, px));
        } else {
            previous = None;
        }
        rows.push(row);
    }

    let matched = rows.iter().filter(|r| r["returns"].is_array()).count();
    let mut windows = json!({});
    for n in SUMMARY_WINDOWS {
        windows[n.to_string()] = json!(summarize(&rows, n));
    }
    let mut last = json!({});
    for n in SUMMARY_WINDOWS {
        last[n.to_string()] = json!((n..=rows.len()).rev().find_map(|end| {
            summarize(&rows[..end], n)
                .map(|metrics| json!({"end": rows[end - 1]["session"], "metrics": metrics}))
        }));
    }
    let (tail_range, longest_range) = find_contiguous_runs(&rows, |r| r["returns"].is_array());
    let contiguous_tail = tail_range.and_then(|(s, e)| summarize_contiguous_range(&rows, s, e));
    let longest_contiguous =
        longest_range.and_then(|(s, e)| summarize_contiguous_range(&rows, s, e));

    let ind_short =
        evaluate_single_desk_independent(&agents[0], DESKS[0], prices, now, history_days)?;
    let ind_long =
        evaluate_single_desk_independent(&agents[1], DESKS[1], prices, now, history_days)?;

    let short_min_met = ind_short.longest_intervals >= SHORT_TERM_MIN_SESSIONS
        && ind_short.longest_calendar_span_days >= SHORT_TERM_MIN_CALENDAR_DAYS;
    let long_min_met = ind_long.longest_intervals >= LONG_TERM_MIN_SESSIONS
        && ind_long.longest_calendar_span_days >= LONG_TERM_MIN_CALENDAR_DAYS;

    let horizon_gates = json!([
        {
            "desk": ind_short.desk,
            "observed_contiguous_intervals": ind_short.longest_intervals,
            "min_sessions_required": SHORT_TERM_MIN_SESSIONS,
            "observed_calendar_span_days": ind_short.longest_calendar_span_days,
            "min_calendar_days_required": SHORT_TERM_MIN_CALENDAR_DAYS,
            "meets_minimum_sample": short_min_met,
            "eligible_for_promotion": false,
        },
        {
            "desk": ind_long.desk,
            "observed_contiguous_intervals": ind_long.longest_intervals,
            "min_sessions_required": LONG_TERM_MIN_SESSIONS,
            "observed_calendar_span_days": ind_long.longest_calendar_span_days,
            "min_calendar_days_required": LONG_TERM_MIN_CALENDAR_DAYS,
            "meets_minimum_sample": long_min_met,
            "eligible_for_promotion": false,
        }
    ]);

    let quality = [
        desk_quality(&agents[0], DESKS[0], &mark_audits[0]),
        desk_quality(&agents[1], DESKS[1], &mark_audits[1]),
    ];

    let latest_matched = rows.last().context("no sessions")?["returns"].is_array();
    let mut caveats: Vec<&str> = vec![
        "descriptive_paper_telemetry_only_not_paired_oos_proof",
        "observed_nav_no_2x_friction_stress_or_incumbent_arm",
    ];
    if bundle.source_mode == "offline_snapshot" {
        caveats.push("offline_snapshot_replay");
    }
    if !bundle.is_default_origin {
        caveats.push("non_default_api_base_url");
    }
    if spy_shorter_than_window {
        caveats.push("spy_history_shorter_than_requested_window");
    }
    if !latest_matched {
        caveats.push("latest_session_unmatched");
    }
    if rows.len() > 1 && matched + 1 < rows.len() {
        caveats.push("coverage_gap_in_window");
    }
    if !short_min_met {
        caveats.push("short_term_below_minimum_horizon_sample");
    }
    if !long_min_met {
        caveats.push("long_term_below_minimum_horizon_sample");
    }
    if quality
        .iter()
        .any(|q| q["accounting_inconsistent_snapshots"].as_u64().unwrap_or(0) > 0)
    {
        caveats.push("accounting_inconsistent_snapshots_present");
    }
    if quality
        .iter()
        .any(|q| q["nonzero_cash_flow_snapshots"].as_u64().unwrap_or(0) > 0)
    {
        caveats.push("nonzero_cash_flow_snapshots_present");
    }
    if quality
        .iter()
        .any(|q| q["distinct_funded_capital_levels"].as_u64().unwrap_or(0) > 1)
    {
        caveats.push("funded_capital_changes_present");
    }
    if quality
        .iter()
        .any(|q| q["profile_matches_local_bundle"] != true)
    {
        caveats.push("profile_version_differs_from_local_bundle");
    }
    if quality
        .iter()
        .any(|q| q["recent_runs_match_local_bundle"] != true)
    {
        caveats.push("recent_runs_version_differs_from_local_bundle");
    }
    if quality.iter().any(|q| q["mixed_run_versions"] == true) {
        caveats.push("mixed_template_versions_in_recent_runs");
    }
    if quality
        .iter()
        .any(|q| q["non_verified_fills_in_sample"].as_u64().unwrap_or(0) > 0)
    {
        caveats.push("unverified_or_flagged_fills_present");
    }
    if quality
        .iter()
        .any(|q| q["benchmark_price_mismatches"].as_u64().unwrap_or(0) > 0)
    {
        caveats.push("benchmark_price_mismatch_detected");
    }

    Ok(json!({
        "last_complete": last,
        "as_of": rows.last().context("no sessions")?["session"],
        "latest_matched": latest_matched,
        "matched_intervals": matched,
        "order": [DESKS[0], DESKS[1], DEFAULT_BENCHMARK_SYMBOL],
        "history_days_requested": bundle.effective_history_days,
        "captured_history_days": bundle.captured_history_days,
        "source_mode": bundle.source_mode,
        "source_origin": bundle.source_origin,
        "windows": windows,
        "contiguous_tail": contiguous_tail,
        "longest_contiguous": longest_contiguous,
        "per_desk_independent": [ind_short.report, ind_long.report],
        "horizon_gates": horizon_gates,
        "quality": quality,
        "caveats": caveats,
        "sessions": rows,
        "recent_samples": [usage(&agents[0]), usage(&agents[1])],
    }))
}

pub(crate) fn evaluate_bundle(bundle: &RawBundle) -> Result<Value> {
    let agents: [Export; 2] = [
        serde_json::from_slice(&bundle.desks[0])?,
        serde_json::from_slice(&bundle.desks[1])?,
    ];
    for (i, s) in agents.iter().enumerate() {
        validate(s, DESKS[i], bundle.now)?;
    }
    let doc: Value = serde_json::from_slice(&bundle.spy)?;
    let capture = doc["series"]["provenance"]["capturedAtUtc"]
        .as_str()
        .context("missing SPY vintage")?
        .parse::<DateTime<Utc>>()?;
    ensure!(capture <= bundle.now, "future SPY vintage");
    let mut prices = spy_prices(&doc)?;
    prices.retain(|day, _| close(*day) <= capture);
    if prices.is_empty() {
        bail!("no completed SPY bars at or before SPY capture vintage");
    }
    let mut report = analyze(&agents, &prices, bundle)?;
    report["source_sha256"] = json!([
        super::sha(&bundle.desks[0]),
        super::sha(&bundle.desks[1]),
        super::sha(&bundle.spy),
    ]);
    report["spy_capture"] = json!(capture);
    report["captured_at_utc"] = json!(bundle.now);
    if let Some(manifest) = &bundle.manifest_sha256 {
        report["inputs_manifest_sha256"] = json!(manifest);
    }
    Ok(report)
}

pub async fn collect_with_options(opts: &CollectOptions<'_>) -> Result<Value> {
    if let Some(dir) = opts.save_snapshot_dir {
        snapshot::check_snapshot_destination_available(dir)?;
    }
    let bundle = snapshot::fetch_live(&DESKS, opts.history_days, opts.api_base_url).await?;
    // Validate and compute before persisting so corrupt feeds never write snapshots.
    let mut report = evaluate_bundle(&bundle)?;
    if let Some(dir) = opts.save_snapshot_dir {
        let manifest_sha = snapshot::save_snapshot(dir, &DESKS, &bundle)?;
        report["inputs_manifest_sha256"] = json!(manifest_sha);
    }
    Ok(report)
}

pub fn collect_from_snapshot(dir: &Path, days_override: Option<u32>) -> Result<Value> {
    let bundle = snapshot::load_snapshot(dir, &DESKS, days_override)?;
    evaluate_bundle(&bundle)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn day(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }
    #[test]
    fn registered_calendar_and_dst() {
        assert_eq!(sessions(day("2027-01-11"), day("2027-04-30")).len(), 77);
        assert_eq!(sessions(day("2027-01-11"), day("2028-02-29")).len(), 286);
        assert_eq!(sessions(day("2027-01-04"), day("2027-01-10")).len(), 5);
        assert_eq!(
            close(day("2026-12-24")).to_rfc3339(),
            "2026-12-24T18:00:00+00:00"
        );
        assert!(!is_xnys_trading_day(day("2026-12-25")));
        assert_eq!(
            close(day("2027-03-12")).to_rfc3339(),
            "2027-03-12T21:00:00+00:00"
        );
        assert_eq!(
            close(day("2027-03-15")).to_rfc3339(),
            "2027-03-15T20:00:00+00:00"
        );
    }
}
