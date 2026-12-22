//! Public system paper diagnostics only. Never score a live or experimental account here.
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use quant_agent::{
    config::DEFAULT_API_BASE_URL,
    permission::{is_xnys_trading_day, xnys_early_close_time_et},
    replay::parse_ohlcv_bars,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const DESKS: [&str; 2] = ["short-term-alpha", "long-term-player"];
const MAX_RESPONSE: usize = 32 * 1024 * 1024;
const MARK_MINUTES: i64 = 65;
const HISTORY: i64 = 45;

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

async fn get(client: &reqwest::Client, path: &str) -> Result<Vec<u8>> {
    let mut response = client
        .get(format!("{DEFAULT_API_BASE_URL}{path}"))
        .send()
        .await?;
    ensure!(
        response.status().is_success(),
        "public feed status {}",
        response.status()
    );
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            data.len() + chunk.len() <= MAX_RESPONSE,
            "oversize public export"
        );
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

#[derive(Deserialize)]
struct Point {
    as_of_utc: DateTime<Utc>,
    equity_nav: f64,
    net_cash_flow_usd: f64,
    net_funded_capital_usd: f64,
    accounting_consistent: bool,
}
#[derive(Deserialize)]
struct Export {
    agent: Value,
    equity_curve: Vec<Point>,
    recent_runs: Vec<Value>,
}
fn validate(s: &Export, desk: &str, now: DateTime<Utc>) -> Result<()> {
    let a = &s.agent;
    ensure!(
        a["agent_id"] == format!("ag_{desk}")
            && a["active_template_slug"] == format!("system-{desk}")
            && a["execution_env"] == "paper"
            && a["benchmark_symbol"] == "SPY"
            && a["provenance_tier"] == "system_reference",
        "paper identity mismatch"
    );
    ensure!(
        !s.equity_curve.is_empty()
            && s.equity_curve
                .windows(2)
                .all(|w| w[0].as_of_utc < w[1].as_of_utc)
            && s.equity_curve.last().unwrap().as_of_utc <= now,
        "empty, unordered or future curve"
    );
    Ok(())
}
fn usage(s: &Export) -> Value {
    let mut versions = BTreeSet::new();
    let mut known = 0;
    let mut tokens = 0u128;
    for row in &s.recent_runs {
        if let Some(version) = row["template_version"].as_str() {
            versions.insert(version);
        }
        if let (Some(a), Some(b)) = (row["input_tokens"].as_u64(), row["output_tokens"].as_u64()) {
            if a > 0 && b > 0 {
                tokens += u128::from(a) + u128::from(b);
                known += 1;
            }
        }
    }
    json!({"recent_runs":s.recent_runs.len(),"runs_with_both_token_counts":known,
        "known_tokens_in_sample":(known>0).then_some(tokens),"run_versions":versions,
        "profile_version":s.agent["active_template_version"]})
}

fn mark(curve: &[Point], day: NaiveDate) -> Result<&Point> {
    let at = close(day);
    let p = curve
        .get(curve.partition_point(|p| p.as_of_utc < at))
        .context("missing close")?;
    ensure!(
        p.as_of_utc.with_timezone(&New_York).date_naive() == day,
        "missing close"
    );
    ensure!(
        p.as_of_utc <= at + Duration::minutes(MARK_MINUTES),
        "late close"
    );
    ensure!(
        p.equity_nav > 0.0 && p.net_funded_capital_usd > 0.0 && p.accounting_consistent,
        "invalid accounting"
    );
    Ok(p)
}
fn interval(curve: &[Point], start: DateTime<Utc>, end: DateTime<Utc>) -> Result<f64> {
    let lo = curve.partition_point(|p| p.as_of_utc < start);
    let hi = curve.partition_point(|p| p.as_of_utc <= end);
    let chunk = &curve[lo..hi];
    ensure!(
        chunk.len() >= 2
            && chunk.iter().all(|p| p.net_cash_flow_usd == 0.0
                && p.net_funded_capital_usd == chunk[0].net_funded_capital_usd),
        "funding change"
    );
    Ok(chunk.last().unwrap().equity_nav / chunk[0].equity_nav - 1.0)
}
fn spy_prices(doc: &Value) -> Result<BTreeMap<NaiveDate, f64>> {
    let series = &doc["series"];
    ensure!(
        series["symbol"] == "SPY"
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
                && b.low > 0.0
                && b.low <= b.open.min(b.close) + 0.0002
                && b.high + 0.0002 >= b.open.max(b.close)
                && out.insert(day, b.close).is_none(),
            "invalid SPY bar"
        );
    }
    Ok(out)
}
fn summarize(rows: &[Value], n: usize) -> Option<Value> {
    let slice = rows.get(rows.len().checked_sub(n)?..)?;
    let mut growth = [1.0_f64; 3];
    let mut peaks = growth;
    let mut drawdowns = [0.0_f64; 3];
    for row in slice {
        for i in 0..3 {
            growth[i] *= 1.0 + row["returns"][i].as_f64()?;
            peaks[i] = peaks[i].max(growth[i]);
            drawdowns[i] = drawdowns[i].max(1.0 - growth[i] / peaks[i]);
        }
    }
    Some(
        json!({"returns":growth.map(|g|g-1.0),"max_drawdown":drawdowns,
        "excess_over_spy":[growth[0]-growth[2],growth[1]-growth[2]]}),
    )
}

fn analyze(
    agents: &[Export; 2],
    prices: &BTreeMap<NaiveDate, f64>,
    now: DateTime<Utc>,
) -> Result<Value> {
    let date = now.with_timezone(&New_York).date_naive();
    let mut days = sessions(date - Duration::days(HISTORY), date);
    days.retain(|d| close(*d) + Duration::minutes(MARK_MINUTES) <= now);
    let mut rows = Vec::new();
    let mut previous = None;
    for d in days {
        let mut row = json!({"session":d});
        let mut times = [close(d); 2];
        let mut complete = true;
        for (i, agent) in agents.iter().enumerate() {
            row[DESKS[i]] = match mark(&agent.equity_curve, d) {
                Ok(p) => {
                    times[i] = p.as_of_utc;
                    json!({"time":p.as_of_utc,"nav":p.equity_nav,"funding":p.net_funded_capital_usd})
                }
                Err(e) => {
                    complete = false;
                    json!({"gap":e.to_string()})
                }
            };
        }
        row["spy_close"] = json!(prices.get(&d));
        if let Some(&px) = prices.get(&d).filter(|_| complete) {
            if let Some((prior, base)) = previous {
                let prior: [DateTime<Utc>; 2] = prior;
                let base: f64 = base;
                let a = interval(&agents[0].equity_curve, prior[0], times[0]);
                let b = interval(&agents[1].equity_curve, prior[1], times[1]);
                if let (Ok(x), Ok(y)) = (a, b) {
                    row["returns"] = json!([x, y, px / base - 1.0]);
                } else {
                    row["gap"] = json!("funding change");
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
    for n in [1, 5, 21] {
        windows[n.to_string()] = json!(summarize(&rows, n));
    }
    let mut last = json!({});
    for n in [1, 5, 21] {
        last[n.to_string()] =
            json!((n..=rows.len())
                .rev()
                .find_map(|end| summarize(&rows[..end], n)
                    .map(|metrics| json!({"end":rows[end-1]["session"],"metrics":metrics}))));
    }
    Ok(
        json!({"last_complete":last,"as_of":rows.last().context("no sessions")?["session"],
        "latest_matched":rows.last().unwrap()["returns"].is_array(),
        "matched_intervals":matched,"order":[DESKS[0],DESKS[1],"SPY"],
        "windows":windows,"sessions":rows,"recent_samples":[usage(&agents[0]),usage(&agents[1])] }),
    )
}

pub async fn collect() -> Result<Value> {
    let client = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let paper = |desk: &str| format!("/api/v1/platform/arena/agents/ag_{desk}");
    let a = get(&client, &paper(DESKS[0])).await?;
    let b = get(&client, &paper(DESKS[1])).await?;
    let spy = get(&client, "/api/v1/ohlcv/SPY?bars=60").await?;
    let now = Utc::now();
    let agents = [serde_json::from_slice(&a)?, serde_json::from_slice(&b)?];
    for (i, s) in agents.iter().enumerate() {
        validate(s, DESKS[i], now)?;
    }
    let doc: Value = serde_json::from_slice(&spy)?;
    let capture = doc["series"]["provenance"]["capturedAtUtc"]
        .as_str()
        .context("missing SPY vintage")?
        .parse::<DateTime<Utc>>()?;
    ensure!(capture <= now, "future SPY vintage");
    let mut prices = spy_prices(&doc)?;
    prices.retain(|day, _| close(*day) <= capture);
    let mut report = analyze(&agents, &prices, now)?;
    report["source_sha256"] = json!([super::sha(&a), super::sha(&b), super::sha(&spy)]);
    report["spy_capture"] = json!(capture);
    Ok(report)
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
    #[test]
    fn archived_paper_returns_compound_and_never_cross_missing_sessions() {
        let mut rows: Vec<_> =
            include_str!("../../docs/evidence/2026-12-21/paper-observations.csv")
                .lines()
                .skip(2)
                .map(|line| {
                    let values: Vec<_> = line
                        .split(',')
                        .skip(1)
                        .take(3)
                        .map(|n| n.parse::<f64>().unwrap() / 100.)
                        .collect();
                    json!({"returns":values})
                })
                .collect();
        let all = summarize(&rows, 8).unwrap();
        for (i, expected) in [-0.03891, -0.00574, -0.00277].into_iter().enumerate() {
            assert!((all["returns"][i].as_f64().unwrap() - expected).abs() < 0.00001);
        }
        let five = summarize(&rows, 5).unwrap();
        assert!((five["max_drawdown"][0].as_f64().unwrap() - 0.03398209646186334).abs() < 1e-10);
        assert!(summarize(&rows, 21).is_none());
        rows.remove(6);
        rows.insert(6, Value::Null);
        assert!(summarize(&rows, 5).is_none());
        assert!(summarize(&rows, 1).is_some());
    }
}
