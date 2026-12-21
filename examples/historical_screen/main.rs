//! Diagnostic only: ETF rules and public paper observations are separate experiments.
mod challenge;
mod engine;
mod paper;
#[path = "../shared/sign.rs"]
mod sign;

use anyhow::{ensure, Context, Result};
use chrono::{Datelike, NaiveDate, Weekday};
use clap::Parser;
use quant_agent::replay::{parse_ohlcv_bars, CausalBar};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Parser)]
struct Args {
    /// Directory of platform daily bar JSON exports, one SYMBOL.json per fund.
    #[arg(long)]
    bars: PathBuf,
    /// Optional directory of public paper-only reference exports.
    #[arg(long)]
    paper: Option<PathBuf>,
    /// Run only the observed portfolio comparison. Requires paper and SPY exports.
    #[arg(long, requires = "paper")]
    paper_only: bool,
    /// Add the separately registered ETF challengers and all stress diagnostics.
    #[arg(long, conflicts_with = "paper_only")]
    challenge: bool,
}

#[derive(Deserialize)]
struct Tactical {
    universe: Vec<String>,
    signal_lookback: usize,
    rebalance_every: usize,
    slots: usize,
    retention_rank: usize,
    market_sma: usize,
}
#[derive(Deserialize)]
struct Ownership {
    universe: Vec<String>,
    rebalance_every: usize,
    band: f64,
    followup_targets: BTreeMap<String, f64>,
}
#[derive(Deserialize)]
struct Paper {
    first_date: NaiveDate,
    last_date: NaiveDate,
    close_tolerance_minutes: i64,
    expected_sessions: usize,
}
#[derive(Deserialize)]
struct Spec {
    classification: String,
    benchmark: String,
    start_open: NaiveDate,
    end_open: NaiveDate,
    later_segment: NaiveDate,
    cost_bps_per_side: [u32; 2],
    rolling_sessions: Vec<usize>,
    short_term: Tactical,
    long_term: Ownership,
    paper: Paper,
}
const SPEC: &str = include_str!("../../docs/historical-screen.json");

struct History {
    bars: BTreeMap<NaiveDate, CausalBar>,
    fingerprint: String,
    capture: String,
}

fn read_history(dir: &Path, symbol: &str) -> Result<History> {
    let path = dir.join(format!("{symbol}.json"));
    let bytes = std::fs::read(path).with_context(|| format!("missing history for {symbol}"))?;
    let doc: Value = serde_json::from_slice(&bytes)?;
    let series = &doc["series"];
    let prov = &series["provenance"];
    ensure!(
        series["symbol"] == symbol && prov["priceBasis"] == "PRICE_BASIS_SPLIT_AND_DIVIDEND",
        "{symbol}: unverified symbol or incompatible price basis"
    );
    let capture = prov["capturedAtUtc"]
        .as_str()
        .context("missing capture timestamp")?
        .to_owned();
    let rows = series["bars"].as_array().context("missing bars")?;
    let parsed = parse_ohlcv_bars(&doc, None);
    ensure!(
        !parsed.is_empty() && parsed.len() == rows.len(),
        "{symbol}: missing or invalid bars"
    );
    let mut bars = BTreeMap::new();
    let mut previous: Option<f64> = None;
    for bar in parsed {
        let day = bar.date.parse::<NaiveDate>()?;
        ensure!(
            !matches!(day.weekday(), Weekday::Sat | Weekday::Sun),
            "{symbol}: invalid session {day}"
        );
        ensure!(
            bar.low > 0.0
                && bar.low <= bar.open.min(bar.close) + 0.0002
                && bar.high + 0.0002 >= bar.open.max(bar.close),
            "{symbol}: inconsistent OHLC on {day}"
        );
        // Reject gross split/discontinuity candidates. Never trim a bad observation to improve a result.
        if let Some(close) = previous {
            ensure!(
                (0.6..=1.5).contains(&(bar.open / close)),
                "{symbol}: verify discontinuity at {day}"
            );
        }
        previous = Some(bar.close);
        ensure!(
            bars.insert(day, bar).is_none(),
            "{symbol}: duplicate date {day}"
        );
    }
    Ok(History {
        bars,
        fingerprint: hex::encode(Sha256::digest(bytes)),
        capture,
    })
}

fn run(dir: &Path, paper: Option<&Path>, paper_only: bool, challenge: bool) -> Result<Value> {
    let spec: Spec = serde_json::from_str(SPEC)?;
    let spy = read_history(dir, &spec.benchmark)?;
    let mut report = json!({"classification":spec.classification,"eligible_for_promotion":false,
        "spec_sha256":hex::encode(Sha256::digest(SPEC)),"benchmark":spec.benchmark,
        "benchmark_export_sha256":spy.fingerprint,"benchmark_captured_at":spy.capture});
    if let Some(p) = paper {
        report["observed_paper"] = paper::analyze(p, &spec, &spy.bars)?;
    }
    if paper_only {
        return Ok(report);
    }
    let t = &spec.short_term;
    ensure!(
        t.slots > 0
            && t.slots <= t.retention_rank
            && t.retention_rank <= t.universe.len()
            && t.rebalance_every > 0
            && t.signal_lookback > 0
            && t.market_sma > 0,
        "invalid tactical specification"
    );
    ensure!(
        spec.long_term.rebalance_every > 0
            && !spec.long_term.universe.is_empty()
            && (0.0..1.0).contains(&spec.long_term.band),
        "invalid ownership specification"
    );
    let l = &spec.long_term;
    ensure!(
        l.followup_targets.len() == l.universe.len()
            && l.universe
                .iter()
                .all(|sym| l.followup_targets.contains_key(sym))
            && (l.followup_targets.values().sum::<f64>() - 1.0).abs() < 1e-12,
        "invalid follow-up basket"
    );
    for universe in [&t.universe, &spec.long_term.universe] {
        ensure!(
            universe.iter().collect::<BTreeSet<_>>().len() == universe.len(),
            "repeated symbol"
        );
    }
    let dates: Vec<_> = spy.bars.range(..=spec.end_open).map(|(d, _)| *d).collect();
    let first = dates
        .binary_search(&spec.start_open)
        .ok()
        .context("start open missing")?;
    let extension = challenge.then(challenge::Plan::load).transpose()?;
    let warmup = t
        .market_sma
        .max(t.signal_lookback + 1)
        .max(extension.as_ref().map_or(0, |plan| plan.warmup()));
    ensure!(
        first >= warmup
            && dates.last() == Some(&spec.end_open)
            && spec.start_open < spec.later_segment
            && spec.later_segment < spec.end_open,
        "missing endpoints or warmup"
    );
    let dates = &dates[first - warmup..];
    ensure!(
        dates.windows(2).all(|d| (d[1] - d[0]).num_days() <= 5),
        "benchmark calendar gap"
    );
    let mut markets = BTreeMap::from([(spec.benchmark.clone(), spy)]);
    for sym in t.universe.iter().chain(&spec.long_term.universe) {
        if !markets.contains_key(sym) {
            markets.insert(sym.clone(), read_history(dir, sym)?);
        }
    }
    if let Some(plan) = &extension {
        for sym in plan.symbols() {
            if !markets.contains_key(&sym) {
                markets.insert(sym.clone(), read_history(dir, &sym)?);
            }
        }
    }
    let mut panel = BTreeMap::new();
    let mut provenance = BTreeMap::new();
    for (sym, hist) in &markets {
        let bars = hist.bars.range(dates[0]..=spec.end_open);
        ensure!(
            bars.clone().map(|(d, _)| d).eq(dates.iter()),
            "{sym}: calendar mismatch"
        );
        panel.insert(sym.clone(), bars.map(|(_, b)| b).collect::<Vec<_>>());
        provenance.insert(
            sym,
            json!({"capture":hist.capture,"sha256":hist.fingerprint}),
        );
    }
    report["inputs"] = json!(provenance);
    report["etf_experiments"] = engine::screen(&spec, dates, warmup, &panel)?;
    report["hindsight_bound"] = engine::bound(&spec, dates, warmup, &panel);
    if let Some(plan) = extension {
        report["challenge"] = plan.evaluate(&spec, dates, warmup, &panel)?;
    }
    Ok(report)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let report = run(
        &args.bars,
        args.paper.as_deref(),
        args.paper_only,
        args.challenge,
    )?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
