//! Immutable, checksummed Controlled Historical Dataset Pack loader and causal validator.
//!
//! Parses every JSON file strictly from the single-read, SHA-256-verified in-memory buffers
//! returned by `verify_and_read_sha256_manifest_dir` (zero verify-then-re-read TOCTOU).

use crate::fs_safe::{is_clean_opaque_id, verify_and_read_sha256_manifest_dir};
use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use quant_agent::benchmark::{
    BenchmarkReturnBasis, EvaluationMode, SpySession, MAX_SESSION_GAP_CALENDAR_DAYS,
    MAX_SPY_DAILY_RETURN, MIN_SPY_DAILY_RETURN,
};
use quant_agent::config::DEFAULT_BENCHMARK_SYMBOL;
use quant_agent::permission::{is_xnys_trading_day, xnys_early_close_time_et};
use quant_agent::risk::is_valid_symbol_charset;
use quant_agent::symbols::canonicalize_symbol;
use quant_agent::wire::GroundTruthPackProto;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub const DATASET_SCHEMA_VERSION: &str = "controlled-mcp-dataset-v1";
pub const DATASET_MANIFEST_FILE: &str = "inputs.sha256";
const DEFAULT_AS_OF_CUTOFF_ET: &str = "16:00:00";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostSchedule {
    pub commission_bps: f64,
    pub half_spread_bps: f64,
    pub slippage_bps: f64,
}

impl CostSchedule {
    pub fn total_one_side_bps(&self) -> f64 {
        self.commission_bps + self.half_spread_bps + self.slippage_bps
    }

    pub fn validate(&self) -> Result<()> {
        for (name, val) in [
            ("commission_bps", self.commission_bps),
            ("half_spread_bps", self.half_spread_bps),
            ("slippage_bps", self.slippage_bps),
        ] {
            ensure!(
                val.is_finite() && val >= 0.0,
                "cost_schedule.{name} must be finite and >= 0 (got {val})"
            );
        }
        let total = self.total_one_side_bps();
        ensure!(
            total.is_finite() && total < 5_000.0,
            "cost_schedule total one-side bps must be < 5000 (got {total})"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatasetManifest {
    pub schema_version: String,
    pub dataset_id: String,
    pub benchmark_symbol: String,
    pub benchmark_return_basis: BenchmarkReturnBasis,
    pub evaluation_mode: EvaluationMode,
    pub predeclared_at: String,
    #[serde(default)]
    pub registration_ref: String,
    pub source_id: String,
    #[serde(deserialize_with = "Option::<String>::deserialize")]
    pub verification_ref: Option<String>,
    pub cost_model_ref: String,
    pub cost_schedule: CostSchedule,
    #[serde(default = "default_cutoff_et")]
    pub as_of_cutoff_et: String,
    pub universe: Vec<String>,
    #[serde(default)]
    pub inverse_etfs: Vec<String>,
    pub anchor_session: String,
    pub sessions: Vec<String>,
}

fn default_cutoff_et() -> String {
    DEFAULT_AS_OF_CUTOFF_ET.to_owned()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalBar {
    pub date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bid: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ask: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpyDayRecord {
    pub date: String,
    pub open: f64,
    pub close: f64,
    pub total_return: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotQuote {
    pub symbol: String,
    pub last_price: f64,
    pub bid: f64,
    pub ask: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<f64>,
    pub as_of_utc: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotNewsItem {
    pub source_ref: String,
    pub headline: String,
    pub symbols: Vec<String>,
    pub available_at_utc: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSnapshot {
    pub as_of_session: String,
    pub as_of_utc: String,
    #[serde(default)]
    pub quotes: BTreeMap<String, SnapshotQuote>,
    #[serde(default)]
    pub ground_truth: BTreeMap<String, GroundTruthPackProto>,
    #[serde(default)]
    pub desk_cards: BTreeMap<String, Value>,
    #[serde(default)]
    pub tactical_cards: BTreeMap<String, Value>,
    #[serde(default)]
    pub opportunities: Vec<Value>,
    #[serde(default)]
    pub options_chains: BTreeMap<String, Value>,
    #[serde(default)]
    pub watchlist: Vec<String>,
    #[serde(default)]
    pub focus_categories: Vec<String>,
    #[serde(default)]
    pub news: Vec<SnapshotNewsItem>,
}

#[derive(Debug, Clone)]
pub struct DatasetPack {
    pub manifest: DatasetManifest,
    pub dataset_manifest_sha256: String,
    pub file_hashes: BTreeMap<String, String>,
    pub anchor_date: NaiveDate,
    pub session_dates: Vec<NaiveDate>,
    pub spy_sessions: Vec<SpySession>,
    pub bars_by_symbol: BTreeMap<String, Vec<(NaiveDate, HistoricalBar)>>,
    pub bar_lookup: BTreeMap<String, BTreeMap<NaiveDate, HistoricalBar>>,
    pub snapshots: BTreeMap<NaiveDate, SessionSnapshot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DatasetValidationSummary {
    pub schema_version: String,
    pub dataset_id: String,
    pub dataset_manifest_sha256: String,
    pub file_count: usize,
    pub benchmark_symbol: String,
    pub evaluation_mode: EvaluationMode,
    pub predeclared_at: String,
    pub anchor_session: String,
    pub first_session: String,
    pub last_session: String,
    pub session_count: usize,
    pub universe: Vec<String>,
    pub cost_model_ref: String,
    pub one_side_friction_bps: f64,
    pub causal_bounds_verified: bool,
}

pub fn parse_strict_date(raw: &str, label: &str) -> Result<NaiveDate> {
    let trimmed = raw.trim();
    ensure!(
        trimmed.len() == 10 && trimmed == raw,
        "{label} must be exact YYYY-MM-DD without padding: `{raw}`"
    );
    NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        .with_context(|| format!("invalid {label} date `{raw}`"))
}

pub fn parse_weekday_date(raw: &str, label: &str) -> Result<NaiveDate> {
    let d = parse_strict_date(raw, label)?;
    ensure!(
        is_xnys_trading_day(d),
        "{label} must be an XNYS trading session (got weekend or holiday `{d}`)"
    );
    Ok(d)
}

pub fn parse_rfc3339_utc(raw: &str, label: &str) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "{label} timestamp must not be empty");
    DateTime::parse_from_rfc3339(trimmed)
        .map(|dt| dt.with_timezone(&Utc))
        .with_context(|| format!("invalid RFC 3339 timestamp for {label}: `{raw}`"))
}

pub fn session_cutoff_utc(session: NaiveDate, cutoff_et: NaiveTime) -> Result<DateTime<Utc>> {
    let naive = session.and_time(cutoff_et);
    let local = New_York
        .from_local_datetime(&naive)
        .earliest()
        .with_context(|| format!("failed resolving ET cutoff for {session} {cutoff_et}"))?;
    Ok(local.with_timezone(&Utc))
}

pub fn session_close_utc(session: NaiveDate) -> Result<DateTime<Utc>> {
    let close_et = xnys_early_close_time_et(session)
        .unwrap_or_else(|| NaiveTime::from_hms_opt(16, 0, 0).expect("valid close time"));
    session_cutoff_utc(session, close_et)
}

pub fn snapshot_is_at_or_after_close(snap: &SessionSnapshot, session: NaiveDate) -> Result<bool> {
    let snap_utc = parse_rfc3339_utc(&snap.as_of_utc, "snapshot.as_of_utc")?;
    let close_utc = session_close_utc(session)?;
    Ok(snap_utc >= close_utc)
}

impl DatasetPack {
    pub fn load(dir: &Path) -> Result<Self> {
        let verified = verify_and_read_sha256_manifest_dir(dir, DATASET_MANIFEST_FILE)?;
        let dataset_manifest_sha256 = verified.manifest_sha256;
        let file_hashes = verified.file_hashes;
        let file_bytes = verified.file_bytes;

        let manifest_bytes = file_bytes
            .get("manifest.json")
            .context("missing checksummed manifest.json")?;
        let manifest: DatasetManifest = serde_json::from_slice(manifest_bytes)
            .context("failed parsing manifest.json (strict schema)")?;
        validate_manifest(&manifest)?;

        let cutoff_time_et = NaiveTime::parse_from_str(&manifest.as_of_cutoff_et, "%H:%M:%S")
            .with_context(|| {
                format!(
                    "invalid manifest.as_of_cutoff_et `{}` (expected HH:MM:SS)",
                    manifest.as_of_cutoff_et
                )
            })?;
        let anchor_date = parse_weekday_date(&manifest.anchor_session, "manifest.anchor_session")?;
        let mut session_dates = Vec::with_capacity(manifest.sessions.len());
        let mut prev = anchor_date;
        for s in &manifest.sessions {
            let d = parse_weekday_date(s, "manifest.sessions")?;
            ensure!(
                d > prev,
                "manifest sessions must be strictly ascending after anchor_session (`{d}` <= `{prev}`)"
            );
            let gap = (d - prev).num_days();
            ensure!(
                gap <= MAX_SESSION_GAP_CALENDAR_DAYS,
                "session gap {gap}d exceeds {MAX_SESSION_GAP_CALENDAR_DAYS}d between `{prev}` and `{d}`"
            );
            session_dates.push(d);
            prev = d;
        }

        // Parse and validate verified spy.json bytes.
        let spy_bytes = file_bytes
            .get("spy.json")
            .context("missing checksummed spy.json")?;
        let spy_records: Vec<SpyDayRecord> =
            serde_json::from_slice(spy_bytes).context("failed parsing spy.json")?;
        ensure!(!spy_records.is_empty(), "spy.json must not be empty");
        let mut spy_by_date = BTreeMap::new();
        let mut prev_spy: Option<NaiveDate> = None;
        for rec in spy_records {
            let d = parse_weekday_date(&rec.date, "spy.json.date")?;
            if let Some(p) = prev_spy {
                ensure!(d > p, "spy.json dates must be strictly ascending");
            }
            ensure!(
                rec.open.is_finite()
                    && rec.open > 0.0
                    && rec.close.is_finite()
                    && rec.close > 0.0
                    && rec.total_return.is_finite()
                    && (MIN_SPY_DAILY_RETURN..=MAX_SPY_DAILY_RETURN).contains(&rec.total_return),
                "invalid SPY bar or total_return on `{d}`"
            );
            spy_by_date.insert(d, rec);
            prev_spy = Some(d);
        }
        let mut spy_sessions = Vec::with_capacity(session_dates.len());
        for &d in &session_dates {
            let rec = spy_by_date
                .get(&d)
                .with_context(|| format!("spy.json missing evaluated session `{d}`"))?;
            spy_sessions.push(SpySession {
                date: rec.date.clone(),
                total_return: rec.total_return,
            });
        }

        // Parse and validate verified bars/<SYMBOL>.json bytes for every universe symbol.
        let half_spread_frac = manifest.cost_schedule.half_spread_bps / 10_000.0;
        let mut bars_by_symbol = BTreeMap::new();
        let mut bar_lookup = BTreeMap::new();
        for sym in &manifest.universe {
            let rel = format!("bars/{sym}.json");
            let raw = file_bytes
                .get(&rel)
                .with_context(|| format!("universe symbol `{sym}` missing checksummed `{rel}`"))?;
            let bars: Vec<HistoricalBar> =
                serde_json::from_slice(raw).with_context(|| format!("failed parsing `{rel}`"))?;
            ensure!(!bars.is_empty(), "`{rel}` must not be empty");

            let mut sorted_bars = Vec::with_capacity(bars.len());
            let mut by_date = BTreeMap::new();
            let mut prev_d: Option<NaiveDate> = None;
            for bar in bars {
                let d = parse_weekday_date(&bar.date, &format!("{rel}.date"))?;
                if let Some(p) = prev_d {
                    ensure!(d > p, "`{rel}` dates must be strictly ascending");
                }
                validate_bar(&rel, d, &bar, half_spread_frac)?;
                by_date.insert(d, bar.clone());
                sorted_bars.push((d, bar));
                prev_d = Some(d);
            }
            ensure!(
                by_date.contains_key(&anchor_date),
                "`{rel}` missing anchor_session `{anchor_date}`"
            );
            for &d in &session_dates {
                ensure!(
                    by_date.contains_key(&d),
                    "`{rel}` missing evaluated session `{d}`"
                );
            }
            bars_by_symbol.insert(sym.clone(), sorted_bars);
            bar_lookup.insert(sym.clone(), by_date);
        }

        // Parse and strictly causally validate verified snapshots/<DATE>.json bytes.
        let required_decision_dates = build_decision_dates(anchor_date, &session_dates);
        let mut snapshots = BTreeMap::new();
        for &d in &required_decision_dates {
            let rel = format!("snapshots/{d}.json");
            let raw = file_bytes
                .get(&rel)
                .with_context(|| format!("missing checksummed point-in-time snapshot `{rel}`"))?;
            let snap: SessionSnapshot =
                serde_json::from_slice(raw).with_context(|| format!("failed parsing `{rel}`"))?;
            validate_snapshot_causality(&snap, d, cutoff_time_et, &manifest.universe)?;
            snapshots.insert(d, snap);
        }

        for (rel, raw) in &file_bytes {
            if let Some(stem) = rel
                .strip_prefix("snapshots/")
                .and_then(|s| s.strip_suffix(".json"))
            {
                let d = parse_weekday_date(stem, "snapshots filename")?;
                if let std::collections::btree_map::Entry::Vacant(slot) = snapshots.entry(d) {
                    let snap: SessionSnapshot = serde_json::from_slice(raw)
                        .with_context(|| format!("failed parsing `{rel}`"))?;
                    validate_snapshot_causality(&snap, d, cutoff_time_et, &manifest.universe)?;
                    slot.insert(snap);
                }
            }
        }

        Ok(Self {
            manifest,
            dataset_manifest_sha256,
            file_hashes,
            anchor_date,
            session_dates,
            spy_sessions,
            bars_by_symbol,
            bar_lookup,
            snapshots,
        })
    }

    /// Decision-to-fill causal session pairs:
    /// `(anchor_session -> sessions[0]), (sessions[0] -> sessions[1]), ..., (sessions[N-2] -> sessions[N-1])`.
    pub fn causal_pairs(&self) -> Vec<(NaiveDate, NaiveDate)> {
        let mut out = Vec::with_capacity(self.session_dates.len());
        let mut decision = self.anchor_date;
        for &fill in &self.session_dates {
            out.push((decision, fill));
            decision = fill;
        }
        out
    }

    pub fn snapshot_for(&self, session: NaiveDate) -> Result<&SessionSnapshot> {
        self.snapshots
            .get(&session)
            .with_context(|| format!("no frozen snapshot for as_of_session `{session}`"))
    }

    pub fn bar_on(&self, symbol: &str, session: NaiveDate) -> Option<&HistoricalBar> {
        let sym = canonicalize_symbol(symbol);
        self.bar_lookup.get(&sym)?.get(&session)
    }

    /// Strictly causal bar slice: returns ONLY bars with `date <= as_of_session`.
    pub fn bars_up_to(&self, symbol: &str, as_of_session: NaiveDate) -> Vec<&HistoricalBar> {
        let sym = canonicalize_symbol(symbol);
        let Some(series) = self.bars_by_symbol.get(&sym) else {
            return Vec::new();
        };
        series
            .iter()
            .take_while(|(d, _)| *d <= as_of_session)
            .map(|(_, b)| b)
            .collect()
    }

    pub fn validation_summary(&self) -> DatasetValidationSummary {
        DatasetValidationSummary {
            schema_version: self.manifest.schema_version.clone(),
            dataset_id: self.manifest.dataset_id.clone(),
            dataset_manifest_sha256: self.dataset_manifest_sha256.clone(),
            file_count: self.file_hashes.len(),
            benchmark_symbol: self.manifest.benchmark_symbol.clone(),
            evaluation_mode: self.manifest.evaluation_mode,
            predeclared_at: self.manifest.predeclared_at.clone(),
            anchor_session: self.anchor_date.to_string(),
            first_session: self.session_dates[0].to_string(),
            last_session: self.session_dates[self.session_dates.len() - 1].to_string(),
            session_count: self.session_dates.len(),
            universe: self.manifest.universe.clone(),
            cost_model_ref: self.manifest.cost_model_ref.clone(),
            one_side_friction_bps: self.manifest.cost_schedule.total_one_side_bps(),
            causal_bounds_verified: true,
        }
    }
}

fn build_decision_dates(anchor: NaiveDate, sessions: &[NaiveDate]) -> Vec<NaiveDate> {
    let mut dates = Vec::with_capacity(sessions.len());
    dates.push(anchor);
    if sessions.len() > 1 {
        dates.extend_from_slice(&sessions[..sessions.len() - 1]);
    }
    dates
}

fn validate_manifest(m: &DatasetManifest) -> Result<()> {
    ensure!(
        m.schema_version == DATASET_SCHEMA_VERSION,
        "unsupported dataset schema_version `{}` (expected `{DATASET_SCHEMA_VERSION}`)",
        m.schema_version
    );
    ensure!(
        is_clean_opaque_id(&m.dataset_id),
        "manifest.dataset_id must be a clean opaque ASCII identifier"
    );
    ensure!(
        canonicalize_symbol(&m.benchmark_symbol) == DEFAULT_BENCHMARK_SYMBOL,
        "manifest.benchmark_symbol must be `{DEFAULT_BENCHMARK_SYMBOL}`"
    );
    ensure!(
        m.benchmark_return_basis == BenchmarkReturnBasis::TotalReturn,
        "manifest.benchmark_return_basis must be `total_return`"
    );
    parse_strict_date(&m.predeclared_at, "manifest.predeclared_at")?;
    ensure!(
        !m.registration_ref.chars().any(char::is_control),
        "manifest.registration_ref must not contain control characters"
    );
    if let Some(ref vref) = m.verification_ref {
        ensure!(
            !vref.chars().any(char::is_control),
            "manifest.verification_ref must not contain control characters"
        );
    }
    ensure!(
        !m.source_id.trim().is_empty() && !m.source_id.chars().any(char::is_control),
        "manifest.source_id must be non-empty without control characters"
    );
    ensure!(
        !m.cost_model_ref.trim().is_empty() && !m.cost_model_ref.chars().any(char::is_control),
        "manifest.cost_model_ref must be non-empty without control characters"
    );
    m.cost_schedule.validate()?;
    ensure!(
        !m.universe.is_empty(),
        "manifest.universe must contain at least one symbol"
    );
    let mut prev_sym: Option<&str> = None;
    for sym in &m.universe {
        let canon = canonicalize_symbol(sym);
        ensure!(
            canon == *sym && is_valid_symbol_charset(&canon),
            "manifest.universe symbol `{sym}` must be canonical uppercase ticker"
        );
        if let Some(p) = prev_sym {
            ensure!(
                sym.as_str() > p,
                "manifest.universe must be strictly sorted and deduplicated (`{sym}` after `{p}`)"
            );
        }
        prev_sym = Some(sym.as_str());
    }
    let universe_set: BTreeSet<&str> = m.universe.iter().map(String::as_str).collect();
    let mut prev_inv: Option<&str> = None;
    for sym in &m.inverse_etfs {
        let canon = canonicalize_symbol(sym);
        ensure!(
            canon == *sym && is_valid_symbol_charset(&canon),
            "manifest.inverse_etfs symbol `{sym}` must be canonical uppercase ticker"
        );
        ensure!(
            universe_set.contains(sym.as_str()),
            "manifest.inverse_etfs symbol `{sym}` must appear in manifest.universe"
        );
        if let Some(p) = prev_inv {
            ensure!(
                sym.as_str() > p,
                "manifest.inverse_etfs must be strictly sorted and deduplicated (`{sym}` after `{p}`)"
            );
        }
        prev_inv = Some(sym.as_str());
    }
    ensure!(
        !m.sessions.is_empty(),
        "manifest.sessions must contain at least one trading session"
    );
    Ok(())
}

fn validate_bar(
    rel: &str,
    date: NaiveDate,
    bar: &HistoricalBar,
    half_spread_frac: f64,
) -> Result<()> {
    ensure!(
        bar.open.is_finite()
            && bar.high.is_finite()
            && bar.low.is_finite()
            && bar.close.is_finite()
            && bar.volume.is_finite()
            && bar.open > 0.0
            && bar.low > 0.0
            && bar.close > 0.0
            && bar.high >= bar.open.max(bar.close)
            && bar.low <= bar.open.min(bar.close)
            && bar.volume >= 0.0,
        "invalid OHLCV values in `{rel}` on `{date}`"
    );
    if let Some(bid) = bar.bid {
        ensure!(
            bid.is_finite() && bid > 0.0,
            "invalid bar bid in `{rel}` on `{date}`: {bid}"
        );
    }
    if let Some(ask) = bar.ask {
        ensure!(
            ask.is_finite() && ask > 0.0,
            "invalid bar ask in `{rel}` on `{date}`: {ask}"
        );
    }
    let eff_bid = bar.bid.unwrap_or(bar.close * (1.0 - half_spread_frac));
    let eff_ask = bar.ask.unwrap_or(bar.close * (1.0 + half_spread_frac));
    ensure!(
        eff_bid.is_finite() && eff_ask.is_finite() && eff_bid > 0.0 && eff_ask >= eff_bid,
        "invalid or crossed effective bid/ask in `{rel}` on `{date}` ({eff_bid} / {eff_ask})"
    );
    Ok(())
}

fn validate_canonical_map_keys<T>(
    map: &BTreeMap<String, T>,
    label: &str,
    date: NaiveDate,
) -> Result<()> {
    for sym in map.keys() {
        let canon = canonicalize_symbol(sym);
        ensure!(
            canon == *sym && is_valid_symbol_charset(&canon),
            "{label} key `{sym}` must be a canonical uppercase ticker on `{date}`"
        );
    }
    Ok(())
}

fn validate_snapshot_causality(
    snap: &SessionSnapshot,
    expected_session: NaiveDate,
    cutoff_et: NaiveTime,
    universe: &[String],
) -> Result<()> {
    let snap_date = parse_weekday_date(&snap.as_of_session, "snapshot.as_of_session")?;
    ensure!(
        snap_date == expected_session,
        "snapshot as_of_session `{snap_date}` does not match filename date `{expected_session}`"
    );
    let cutoff_utc = session_cutoff_utc(expected_session, cutoff_et)?;
    let snap_utc = parse_rfc3339_utc(&snap.as_of_utc, "snapshot.as_of_utc")?;
    ensure!(
        snap_utc <= cutoff_utc,
        "causal violation in snapshot `{expected_session}`: as_of_utc `{snap_utc}` > cutoff `{cutoff_utc}`"
    );

    validate_canonical_map_keys(&snap.desk_cards, "snapshot.desk_cards", expected_session)?;
    validate_canonical_map_keys(
        &snap.tactical_cards,
        "snapshot.tactical_cards",
        expected_session,
    )?;
    validate_canonical_map_keys(
        &snap.options_chains,
        "snapshot.options_chains",
        expected_session,
    )?;

    let universe_set: BTreeSet<&str> = universe.iter().map(String::as_str).collect();
    for (sym, q) in &snap.quotes {
        let canon = canonicalize_symbol(sym);
        ensure!(
            canon == *sym
                && is_valid_symbol_charset(&canon)
                && canonicalize_symbol(&q.symbol) == canon,
            "snapshot quote symbol mismatch `{sym}` vs `{}` on `{expected_session}`",
            q.symbol
        );
        ensure!(
            q.last_price.is_finite()
                && q.last_price > 0.0
                && q.bid.is_finite()
                && q.bid > 0.0
                && q.ask.is_finite()
                && q.ask >= q.bid,
            "invalid quote numbers for `{sym}` on `{expected_session}`"
        );
        if let Some(vol) = q.volume {
            ensure!(
                vol.is_finite() && vol >= 0.0,
                "invalid quote volume for `{sym}` on `{expected_session}`: {vol}"
            );
        }
        let q_utc = parse_rfc3339_utc(&q.as_of_utc, "quote.as_of_utc")?;
        ensure!(
            q_utc <= snap_utc,
            "causal violation: quote `{sym}` timestamp `{q_utc}` > snapshot `{snap_utc}`"
        );
    }

    for (sym, pack) in &snap.ground_truth {
        let canon = canonicalize_symbol(sym);
        ensure!(
            canon == *sym
                && is_valid_symbol_charset(&canon)
                && canonicalize_symbol(&pack.symbol) == canon,
            "ground_truth symbol mismatch `{sym}` vs `{}` on `{expected_session}`",
            pack.symbol
        );
        ensure!(
            pack.spot_fixed().is_some(),
            "ground_truth `{sym}` missing positive spot_price on `{expected_session}`"
        );
        let gt_utc = parse_rfc3339_utc(&pack.as_of_utc, "ground_truth.as_of_utc")?;
        ensure!(
            gt_utc <= snap_utc,
            "causal violation: ground_truth `{sym}` as_of_utc `{gt_utc}` > snapshot `{snap_utc}`"
        );
        let exp_utc = parse_rfc3339_utc(&pack.expires_at_utc, "ground_truth.expires_at_utc")?;
        ensure!(
            exp_utc > snap_utc,
            "ground_truth `{sym}` expired at `{exp_utc}` <= snapshot `{snap_utc}`"
        );
        for opt in &pack.hydrated_options {
            let exp_d =
                parse_strict_date(&opt.expiration, "ground_truth.hydrated_options.expiration")?;
            ensure!(
                exp_d > expected_session,
                "hydrated option `{}` for `{sym}` expired on/before `{expected_session}` (`{exp_d}`)",
                opt.occ_symbol
            );
        }
        if !pack.decision_card_json.trim().is_empty() {
            let parsed: Value =
                serde_json::from_str(&pack.decision_card_json).with_context(|| {
                    format!(
                        "invalid embedded decision_card_json for `{sym}` on `{expected_session}`"
                    )
                })?;
            ensure_no_future_timestamps_in_json(&parsed, snap_utc, expected_session)?;
        }
    }

    for card in snap
        .desk_cards
        .values()
        .chain(snap.tactical_cards.values())
        .chain(snap.opportunities.iter())
    {
        ensure_no_future_timestamps_in_json(card, snap_utc, expected_session)?;
    }

    for (sym, chain) in &snap.options_chains {
        ensure_no_future_timestamps_in_json(chain, snap_utc, expected_session)?;
        for array_key in ["contracts", "calls", "puts"] {
            if let Some(contracts) = chain.get(array_key).and_then(Value::as_array) {
                for c in contracts {
                    if let Some(exp) = c.get("expiration").and_then(Value::as_str) {
                        let exp_d = parse_strict_date(
                            exp,
                            &format!("options_chain.{array_key}.expiration"),
                        )?;
                        ensure!(
                            exp_d > expected_session,
                            "options contract in `{array_key}` for `{sym}` expired on/before `{expected_session}` (`{exp_d}`)"
                        );
                    }
                }
            }
        }
    }

    for item in &snap.news {
        ensure!(
            !item.source_ref.trim().is_empty() && !item.headline.trim().is_empty(),
            "snapshot `{expected_session}` contains empty news source_ref or headline"
        );
        let avail = parse_rfc3339_utc(&item.available_at_utc, "news.available_at_utc")?;
        ensure!(
            avail < snap_utc,
            "causal violation: news `{}` available_at_utc `{avail}` must be strictly before snapshot `{snap_utc}`",
            item.source_ref
        );
        for s in &item.symbols {
            let canon = canonicalize_symbol(s);
            ensure!(
                is_valid_symbol_charset(&canon),
                "invalid news symbol `{s}` on `{expected_session}`"
            );
        }
    }

    for w in &snap.watchlist {
        let canon = canonicalize_symbol(w);
        ensure!(
            universe_set.contains(canon.as_str()),
            "snapshot `{expected_session}` watchlist symbol `{w}` is outside manifest.universe"
        );
    }

    Ok(())
}

fn is_timestamp_key(lower: &str) -> bool {
    lower != "expires_at_utc"
        && (lower.ends_with("_at_utc")
            || matches!(
                lower,
                "as_of_utc"
                    | "timestamp_utc"
                    | "published_at"
                    | "available_at"
                    | "decided_at"
                    | "updated_at"
                    | "created_at"
                    | "timestamp"
                    | "event_time"
                    | "ts"
                    | "datetime"
            ))
}

fn parse_epoch_i64_utc(raw: i64, label: &str) -> Result<DateTime<Utc>> {
    // Magnitudes >= 1e11 represent epoch milliseconds (from 1973-03-03 onward);
    // smaller magnitudes represent epoch seconds (covering through year 5138).
    const MILLIS_THRESHOLD: i64 = 100_000_000_000;
    let dt = if raw >= MILLIS_THRESHOLD || raw <= -MILLIS_THRESHOLD {
        DateTime::<Utc>::from_timestamp_millis(raw)
    } else {
        DateTime::<Utc>::from_timestamp(raw, 0)
    };
    dt.with_context(|| format!("out-of-range epoch timestamp for `{label}`: {raw}"))
}

fn parse_timestamp_str_utc(raw: &str, label: &str) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let epoch: i64 = trimmed
            .parse()
            .with_context(|| format!("out-of-range epoch timestamp for `{label}`: `{raw}`"))?;
        return parse_epoch_i64_utc(epoch, label);
    }
    parse_rfc3339_utc(raw, label)
}

fn check_numeric_timestamp(
    key: &str,
    lower: &str,
    v: &Value,
    snap_utc: DateTime<Utc>,
) -> Result<()> {
    let dt = if let Some(i) = v.as_i64() {
        parse_epoch_i64_utc(i, lower)?
    } else if let Some(u) = v.as_u64() {
        bail!("causal violation: embedded `{key}`={u} exceeds supported epoch range");
    } else if let Some(f) = v.as_f64() {
        ensure!(
            f.is_finite() && f >= (i64::MIN as f64) && f <= (i64::MAX as f64),
            "causal violation: embedded `{key}`={f} is non-finite or out of range"
        );
        // Round upward so fractional seconds/millis strictly after snap_utc cannot pass.
        parse_epoch_i64_utc(f.ceil() as i64, lower)?
    } else {
        return Ok(());
    };
    ensure!(
        dt <= snap_utc,
        "causal violation: embedded `{key}`=`{dt}` > snapshot `{snap_utc}`"
    );
    Ok(())
}

/// Recursively inspects JSON timestamp/date fields inside frozen cards/opportunities/chains so no
/// post-cutoff timestamp or date can silently slip into a point-in-time snapshot.
fn ensure_no_future_timestamps_in_json(
    node: &Value,
    snap_utc: DateTime<Utc>,
    snap_date: NaiveDate,
) -> Result<()> {
    match node {
        Value::Array(items) => {
            for item in items {
                ensure_no_future_timestamps_in_json(item, snap_utc, snap_date)?;
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                let lower = k.to_ascii_lowercase();
                if let Some(s) = v.as_str() {
                    if is_timestamp_key(&lower) {
                        let dt = parse_timestamp_str_utc(s, &lower)?;
                        ensure!(
                            dt <= snap_utc,
                            "causal violation: embedded `{k}`=`{dt}` > snapshot `{snap_utc}`"
                        );
                    } else if lower == "period_end" {
                        if s.trim().len() == 10 {
                            let d = parse_strict_date(s, &lower)?;
                            ensure!(
                                d <= snap_date,
                                "causal violation: embedded `{k}`=`{d}` > snapshot `{snap_date}`"
                            );
                        } else {
                            let dt = parse_timestamp_str_utc(s, &lower)?;
                            ensure!(
                                dt <= snap_utc,
                                "causal violation: embedded `{k}`=`{dt}` > snapshot `{snap_utc}`"
                            );
                        }
                    } else if matches!(
                        lower.as_str(),
                        "as_of_date"
                            | "bar_date"
                            | "signal_date"
                            | "filing_date"
                            | "report_date"
                            | "date"
                    ) {
                        let d = parse_strict_date(s, &lower)?;
                        ensure!(
                            d <= snap_date,
                            "causal violation: embedded `{k}`=`{d}` > snapshot `{snap_date}`"
                        );
                    }
                } else if v.is_number() && (is_timestamp_key(&lower) || lower == "period_end") {
                    check_numeric_timestamp(k, &lower, v, snap_utc)?;
                } else {
                    ensure_no_future_timestamps_in_json(v, snap_utc, snap_date)?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}
