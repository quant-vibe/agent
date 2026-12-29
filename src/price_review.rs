//! Read-only intracycle monitoring. A validated decision arms a one-cycle plan.
//! A wake passes observations to the normal decision path, never to a broker.
use crate::{
    adapters::{extract_quote_price, CycleContext},
    broker::alpaca::parse_occ_option_symbol_full,
    config::{AdapterKind, AgentConfig},
    cycle_guards::is_tradeable_session_for_cycle,
    decimal::FixedDecimal as Price,
    engine::{fetch_quotes_chunked, is_candidate_ticker, quote_needs_broker_refresh},
    news_review::Headline,
    permission::{infer_us_market_session_with_mode, ScheduleMode},
    quantvibe_client::QuantVibeClient,
    symbols::canonicalize_symbol,
    ui_config::UiOverridesStore,
    wire::AutoTradeReviewedInvestmentProto as Investment,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

const COOLDOWN: chrono::Duration = chrono::Duration::minutes(3);
const SYMBOL_LARGE_MOVE_COOLDOWN: chrono::Duration = chrono::Duration::minutes(15);
const MAX_AGE: i64 = 300;
const MAX_REVIEW_QUOTE_SPREAD_RATIO: f64 = 0.05;

pub(crate) const GUIDANCE: &str = "For each price_review.watched symbol with a fresh quote, set meaningful price alerts in its run_analysis.reviewed_investments entry. Include key_metrics with label review_above (breakout above current price) and/or review_below (pullback or invalidation below current price), value an absolute positive decimal price string. Choose evidence-based levels for your investment horizon. Ownership alerts require a valuation or thesis review. Avoid reacting to routine short-term noise. Omit unsupported levels. Each review replaces prior levels. These are review alerts only, separate from orders, stops and targets. Check price_review.hits first, verify against fresh evidence and reassess the thesis before acting. A hit alone never justifies a trade.\n\n";

pub(crate) fn guidance(ctx: &CycleContext) -> &'static str {
    if ctx.price_review.is_some() {
        GUIDANCE
    } else {
        ""
    }
}

pub(crate) fn validate(cfg: &AgentConfig) -> Result<(), String> {
    if !matches!(cfg.price_review_poll_seconds, 0 | 15..=300) {
        return Err("price_review_poll_seconds must be zero or 15–300".into());
    }
    if cfg.price_review_move_bps > 10_000
        || (cfg.price_review_move_bps > 0 && cfg.price_review_poll_seconds == 0)
    {
        return Err("price_review_move_bps must be 0–10000 and requires price polling".into());
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Events {
    pub(crate) wake: crate::review_log::Wake,
    pub news_review: Vec<Headline>,
    pub prices: Vec<Hit>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub watched: BTreeSet<String>,
    pub hits: Vec<Hit>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    ReviewAbove,
    ReviewBelow,
    LargeMove,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hit {
    pub symbol: String,
    pub reason: Reason,
    pub baseline: Price,
    pub level: Option<Price>,
    pub observed: Price,
    pub as_of_utc: DateTime<Utc>,
}

fn equity(raw: &str) -> Option<String> {
    is_candidate_ticker(raw).filter(|s| parse_occ_option_symbol_full(s).is_none())
}

impl Request {
    pub(crate) fn new(
        cfg: &AgentConfig,
        watched: &[String],
        mut hits: Vec<Hit>,
        online: bool,
        now: DateTime<Utc>,
    ) -> Option<Self> {
        if !online
            || cfg.price_review_poll_seconds == 0
            || matches!(
                cfg.adapter,
                AdapterKind::Deterministic | AdapterKind::McpExternal
            )
        {
            return None;
        }
        let watched: BTreeSet<_> = watched
            .iter()
            .chain(&cfg.symbols)
            .filter_map(|s| equity(s))
            .collect();
        hits.retain(|h| {
            (h.reason == Reason::LargeMove || watched.contains(&h.symbol))
                && (chrono::Duration::zero()..=chrono::Duration::seconds(MAX_AGE))
                    .contains(&(now - h.as_of_utc))
        });
        if watched.is_empty() && hits.is_empty() && cfg.price_review_move_bps == 0 {
            return None;
        }
        Some(Self { watched, hits })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Observation {
    source: String,
    price: Price,
    at: DateTime<Utc>,
}

fn observation(symbol: &str, v: &Value, now: DateTime<Utc>, age: i64) -> Option<Observation> {
    if v.get("symbol")
        .is_some_and(|s| s.as_str().map(canonicalize_symbol).as_deref() != Some(symbol))
        || v["is_synthetic"] == true
        || matches!(
            v["source"].as_str()?.trim().to_ascii_lowercase().as_str(),
            "" | "missing" | "synthetic"
        )
        || quote_needs_broker_refresh(v, now, age)
    {
        return None;
    }
    let at = v
        .get("as_of_utc")
        .or_else(|| v.get("timestamp_utc"))
        .or_else(|| v.get("event_timestamp_utc"))?
        .as_str()?
        .trim()
        .parse()
        .ok()?;
    let price = extract_quote_price(v)?;
    price.to_decimal_value().ok()?;
    // Reject phantom wide-spread quotes (e.g. thin paper IEX 5%–14% bid-ask flicker)
    // so spread noise never triggers spurious LargeMove LLM wakes.
    if let (Some(bid), Some(ask)) = (
        v.get("bid").or_else(|| v.get("bid_price")).and_then(Value::as_f64),
        v.get("ask").or_else(|| v.get("ask_price")).and_then(Value::as_f64),
    ) {
        if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask > 0.0 {
            if ask < bid {
                return None;
            }
            let mid = (bid + ask) * 0.5;
            if mid > 0.0 && ((ask - bid) / mid) > MAX_REVIEW_QUOTE_SPREAD_RATIO {
                return None;
            }
        }
    }
    Some(Observation {
        price,
        at,
        source: v["source"].as_str()?.trim().to_ascii_lowercase(),
    })
}

// Capture only validated prices. Broker hydration can replace last trades with
// different book midpoints, which are unsuitable for measuring platform moves.
pub(crate) fn market_samples(
    quotes: &BTreeMap<String, Value>,
    now: DateTime<Utc>,
    age: u64,
) -> BTreeMap<String, Observation> {
    quotes
        .iter()
        .filter_map(|(symbol, value)| {
            observation(symbol, value, now, age.min(MAX_AGE as u64) as i64)
                .map(|sample| (symbol.clone(), sample))
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
struct Levels {
    above: Option<Price>,
    below: Option<Price>,
    held: bool,
}

impl Levels {
    fn parse(row: &Investment, spot: Price) -> Option<Self> {
        if !matches!(
            row.asset_type.trim().to_ascii_lowercase().as_str(),
            "equity" | "stock" | "etf"
        ) {
            return None;
        }
        let mut levels = Self::default();
        for metric in &row.key_metrics {
            let target = match metric.label.trim() {
                "review_above" => &mut levels.above,
                "review_below" => &mut levels.below,
                _ => continue,
            };
            let raw = metric.value.trim();
            if target.is_some()
                || raw.len() > 30
                || !raw.bytes().all(|c| c.is_ascii_digit() || c == b'.')
            {
                return None;
            }
            let px = Price::from_str_exact(raw).ok()?;
            px.to_decimal_value().ok()?;
            if !px.is_positive() {
                return None;
            }
            *target = Some(px);
        }
        if levels.above.is_some_and(|p| p <= spot) || levels.below.is_some_and(|p| p >= spot) {
            return None;
        }
        Some(levels)
    }

    fn check(&self, before: Price, after: Price, bps: u64) -> Option<(Reason, Option<Price>)> {
        if self.above.is_some_and(|p| before < p && after >= p) {
            return Some((Reason::ReviewAbove, self.above));
        }
        if self.below.is_some_and(|p| before > p && after <= p) {
            return Some((Reason::ReviewBelow, self.below));
        }
        let diff = after.scaled_nanos().abs_diff(before.scaled_nanos());
        (bps > 0
            && diff.checked_mul(10_000)?
                >= before
                    .scaled_nanos()
                    .unsigned_abs()
                    .checked_mul(bps as u128)?)
        .then_some((Reason::LargeMove, None))
    }
}

#[derive(Debug, Clone)]
struct Entry {
    start: Option<Observation>,
    decision_price: Option<Price>,
    watched: bool,
    local: bool,
    levels: Levels,
}

#[derive(Debug, Clone)]
pub(crate) struct Baseline {
    entries: BTreeMap<String, Entry>,
    age: i64,
    bps: u64,
    interval: Duration,
    captured: DateTime<Utc>,
}

impl Baseline {
    pub(crate) fn capture(
        cfg: &AgentConfig,
        ctx: &CycleContext,
        now: DateTime<Utc>,
        mut samples: BTreeMap<String, Observation>,
    ) -> Option<Self> {
        let request = ctx.price_review.as_ref()?;
        let mut symbols = request.watched.clone();
        let local: BTreeSet<_> = cfg.symbols.iter().filter_map(|s| equity(s)).collect();
        let held: BTreeSet<_> = ctx
            .account
            .positions
            .iter()
            .filter(|p| !p.quantity.is_zero())
            .filter_map(|p| {
                let underlying = parse_occ_option_symbol_full(&p.symbol).map(|v| v.0);
                equity(underlying.as_deref().unwrap_or(&p.symbol))
            })
            .collect();
        let bps = cfg.price_review_move_bps;
        if bps > 0 {
            symbols.extend(equity(&cfg.benchmark_symbol));
            symbols.extend(held.iter().cloned());
        }
        let age = ctx.risk_policy.max_quote_age_seconds.min(MAX_AGE as u64) as i64;
        let entries = symbols
            .into_iter()
            .filter_map(|symbol| {
                let decision_price = ctx
                    .quotes
                    .get(&symbol)
                    .and_then(|q| observation(&symbol, q, now, age))
                    .map(|q| q.price);
                if decision_price.is_none() && bps == 0 {
                    return None;
                }
                let start = samples
                    .remove(&symbol)
                    .filter(|p| p.at <= now && now - p.at <= chrono::Duration::seconds(age));
                let entry = Entry {
                    decision_price,
                    start,
                    watched: request.watched.contains(&symbol),
                    local: local.contains(&symbol),
                    levels: Levels {
                        held: held.contains(&symbol),
                        ..Levels::default()
                    },
                };
                Some((symbol, entry))
            })
            .collect();
        Some(Self {
            entries,
            age,
            bps,
            interval: Duration::from_secs(cfg.price_review_poll_seconds),
            captured: now,
        })
    }

    pub(crate) fn arm(
        mut self,
        rows: &[Investment],
        mode: ScheduleMode,
        extended: bool,
    ) -> Option<Scope> {
        let mut seen = BTreeSet::new();
        for row in rows {
            let sym = canonicalize_symbol(&row.symbol);
            let Some(entry) = self.entries.get_mut(&sym).filter(|e| e.watched) else {
                continue;
            };
            let was_held = entry.levels.held;
            if !seen.insert(sym) {
                entry.levels = Levels {
                    held: was_held,
                    ..Levels::default()
                };
                continue;
            }
            let mut parsed = entry
                .decision_price
                .and_then(|p| Levels::parse(row, p))
                .unwrap_or_default();
            parsed.held = was_held;
            entry.levels = parsed;
        }
        self.entries
            .retain(|_, e| self.bps > 0 || e.levels.above.is_some() || e.levels.below.is_some());
        if self.entries.is_empty() {
            return None;
        }
        for (symbol, entry) in &self.entries {
            if entry.levels.above.is_some() || entry.levels.below.is_some() {
                tracing::info!(
                    symbol = %symbol,
                    above = ?entry.levels.above.map(|v| v.to_string()),
                    below = ?entry.levels.below.map(|v| v.to_string()),
                    "review_level"
                );
            }
        }
        tracing::info!(
            monitored = self.entries.len(),
            thresholds = self
                .entries
                .values()
                .filter(|e| e.levels.above.is_some() || e.levels.below.is_some())
                .count(),
            "armed price reviews for this cycle"
        );
        Some(Scope {
            plan: self,
            mode,
            extended,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scope {
    plan: Baseline,
    mode: ScheduleMode,
    extended: bool,
}

impl Scope {
    fn active(&self, now: DateTime<Utc>) -> bool {
        let session = infer_us_market_session_with_mode(now, None, self.mode);
        self.plan.captured <= now
            && now - self.plan.captured < chrono::Duration::days(1)
            && is_tradeable_session_for_cycle(session, self.extended)
    }
    fn establish_missing_baselines(
        &mut self,
        quotes: &BTreeMap<String, Value>,
        now: DateTime<Utc>,
    ) {
        for (symbol, e) in &mut self.plan.entries {
            let Some(sample) = quotes
                .get(symbol)
                .and_then(|q| observation(symbol, q, now, self.plan.age))
                .filter(|q| q.at > self.plan.captured)
            else {
                continue;
            };
            if e.start
                .as_ref()
                .is_none_or(|old| old.source != sample.source && old.at < sample.at)
            {
                tracing::info!(symbol = %symbol, reason = if e.start.is_some() { "source_changed" } else { "initial" }, "review_anchor");
                e.start = Some(sample);
            }
        }
    }
    pub(crate) fn hits(&self, quotes: &BTreeMap<String, Value>, now: DateTime<Utc>) -> Vec<Hit> {
        self.scan(quotes, now).0
    }

    fn scan(&self, quotes: &BTreeMap<String, Value>, now: DateTime<Utc>) -> (Vec<Hit>, usize) {
        if !self.active(now) {
            return (vec![], 0);
        }
        let mut usable = 0;
        let hits = self
            .plan
            .entries
            .iter()
            .filter_map(|(symbol, e)| {
                let sample = observation(symbol, quotes.get(symbol)?, now, self.plan.age)?;
                usable += 1;
                let start = e.start.as_ref()?;
                if sample.source != start.source
                    || sample.at <= start.at
                    || sample.at <= self.plan.captured
                {
                    return None;
                }
                let (reason, level) = e.levels.check(start.price, sample.price, self.plan.bps)?;
                Some(Hit {
                    symbol: symbol.clone(),
                    reason,
                    level,
                    baseline: start.price,
                    observed: sample.price,
                    as_of_utc: sample.at,
                })
            })
            .collect();
        (hits, usable)
    }
    fn confirm(
        &self,
        quotes: &BTreeMap<String, Value>,
        now: DateTime<Utc>,
        remote: &BTreeSet<String>,
    ) -> Vec<Hit> {
        self.hits(quotes, now)
            .into_iter()
            .filter(|hit| !self.needs_watchlist(hit) || remote.contains(&hit.symbol))
            .collect()
    }

    fn needs_watchlist(&self, hit: &Hit) -> bool {
        self.plan.entries.get(&hit.symbol).is_some_and(|e| {
            if hit.reason == Reason::LargeMove && e.levels.held {
                return false;
            }
            e.watched && !e.local
        })
    }
}

#[derive(Default)]
pub(crate) struct Watcher {
    health: crate::review_log::Health,
    last: Option<DateTime<Utc>>,
    last_symbol_large_move: BTreeMap<String, DateTime<Utc>>,
}

impl Watcher {
    fn ready(&self, now: DateTime<Utc>) -> bool {
        self.last.is_none_or(|at| now - at >= COOLDOWN)
    }

    pub(crate) fn filter_symbol_cooldowns(&self, hits: Vec<Hit>, now: DateTime<Utc>) -> Vec<Hit> {
        hits.into_iter()
            .filter(|h| {
                if h.reason != Reason::LargeMove {
                    return true;
                }
                self.last_symbol_large_move
                    .get(&h.symbol)
                    .is_none_or(|at| now - *at >= SYMBOL_LARGE_MOVE_COOLDOWN)
            })
            .collect()
    }

    fn finish_confirm_round(&mut self, confirmed: &[Hit], candidates: usize, now: DateTime<Utc>) {
        if confirmed.len() < candidates {
            self.health
                .record("prices", "stale_or_unconfirmed", candidates - confirmed.len());
        }
        // Always stamp cooldown after a confirm round (whether triggered or all filtered out /
        // membership fetch failed) so persistent candidate hits cannot hammer the watchlist API.
        self.last = Some(now);
        for h in confirmed {
            if h.reason == Reason::LargeMove {
                self.last_symbol_large_move.insert(h.symbol.clone(), now);
            }
        }
        if !confirmed.is_empty() {
            self.health.record("prices", "triggered", confirmed.len());
        }
    }

    pub(crate) async fn wait(
        &mut self,
        source: Option<&(QuantVibeClient, Scope)>,
        cfg: &AgentConfig,
        store: &UiOverridesStore,
        revision: &str,
    ) -> Vec<Hit> {
        let Some((client, scope)) = source.filter(|(c, _)| c.allows_platform_reads()) else {
            return std::future::pending().await;
        };
        let mut scope = scope.clone();
        let symbols: Vec<_> = scope.plan.entries.keys().cloned().collect();
        let enabled = || crate::cycle_wake::enabled(cfg, store, revision);
        loop {
            tokio::time::sleep(scope.plan.interval).await;
            if !enabled() {
                self.health.record("prices", "disabled_or_reconfigured", 0);
                return std::future::pending().await;
            }
            let now = Utc::now();
            if !scope.active(now) {
                self.health
                    .record("prices", "outside_session_or_expired", 0);
                continue;
            }
            if !self.ready(now) {
                self.health.record("prices", "cooldown", 0);
                continue;
            }
            let Ok(quotes) = fetch_quotes_chunked(client, &symbols).await else {
                self.health.record("prices", "read_failed", 0);
                continue;
            };
            scope.establish_missing_baselines(&quotes, Utc::now());
            let (raw_hits, usable) = scope.scan(&quotes, Utc::now());
            let hits = self.filter_symbol_cooldowns(raw_hits, Utc::now());
            if hits.is_empty() {
                let state = if usable == 0 {
                    "no_fresh_quotes"
                } else if usable < symbols.len() {
                    "partial_quotes"
                } else {
                    "quiet"
                };
                self.health.record("prices", state, usable);
                continue;
            }
            // Recheck platform membership only for a prospective wake. Never trust a removed pin.
            let remote: BTreeSet<_> = if hits.iter().any(|hit| scope.needs_watchlist(hit)) {
                let membership = client.get_agent_watchlist_and_focus(&cfg.agent_id).await;
                if membership.is_err() {
                    self.health
                        .record("prices", "membership_read_failed", hits.len());
                }
                membership
                    .ok()
                    .into_iter()
                    .flat_map(|w| w.symbols)
                    .map(|s| canonicalize_symbol(&s))
                    .collect()
            } else {
                BTreeSet::new()
            };
            if !enabled() {
                return std::future::pending().await;
            }
            let now = Utc::now();
            let candidates = hits.len();
            let hits = scope.confirm(&quotes, now, &remote);
            self.finish_confirm_round(&hits, candidates, now);
            if !hits.is_empty() {
                for h in &hits {
                    tracing::info!(symbol=%h.symbol, reason=?h.reason, level=?h.level, price=%h.observed, "fresh quote triggered early review");
                }
                return hits;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn time(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }
    fn px(s: &str) -> Price {
        Price::from_str_exact(s).unwrap()
    }

    #[test]
    fn config_rejects_busy_loops_and_move_alerts_without_polling() {
        let mut cfg = AgentConfig::parse_txtpb(
            "adapter: \"agent_acp\"\nnews_review_material_only: true\nprice_review_poll_seconds: 30\nprice_review_move_bps: 300"
        ).unwrap();
        assert!(cfg.news_review_material_only);
        assert_eq!(
            (cfg.price_review_poll_seconds, cfg.price_review_move_bps),
            (30, 300)
        );
        let now = Utc::now();
        let watched = vec!["brk-b".into(), "BRK.B".into(), "NVDA270115C00150000".into()];
        let req = Request::new(&cfg, &watched, vec![], true, now).unwrap();
        assert_eq!(req.watched, BTreeSet::from(["BRK.B".into()]));
        assert!(Request::new(&cfg, &watched, vec![], false, now).is_none());
        cfg.adapter = AdapterKind::Deterministic;
        assert!(Request::new(&cfg, &watched, vec![], true, now).is_none());
        for value in [0, 1, 14, 301, u64::MAX] {
            cfg.price_review_poll_seconds = value;
            assert!(cfg.validate().is_err());
        }
        cfg.price_review_poll_seconds = 30;
        cfg.price_review_move_bps = 10_001;
        assert!(cfg.validate().is_err());
        assert_eq!(AgentConfig::default().price_review_poll_seconds, 0);
    }

    #[test]
    fn only_explicit_ordered_price_metrics_can_arm() {
        let mut row:Investment=serde_json::from_value(json!({"asset_type":"equity",
            "target_price":120,"stop_price":90, "key_metrics":[{"label":"review_above","value":"101.01"}]})).unwrap();
        let anchor = px("100");
        for bad in [
            "NaN",
            "$105",
            "999%",
            "1e9",
            "-1",
            "0",
            "100",
            "99",
            "100.0000000001",
            "9999999999999999999999",
        ] {
            row.key_metrics[0].value = bad.to_owned();
            assert!(Levels::parse(&row, anchor).is_none(), "{bad}");
        }
        row.key_metrics[0].value = "101".into();
        row.key_metrics.push(row.key_metrics[0].clone());
        assert!(Levels::parse(&row, anchor).is_none());
        row.key_metrics.clear();
        let levels = Levels::parse(&row, anchor).unwrap();
        assert!(levels.check(anchor, px("120"), 0).is_none());
        assert!(levels.check(anchor, px("90"), 0).is_none());
        assert!(levels.check(anchor, px("102.999999999"), 300).is_none());
        assert_eq!(
            levels.check(anchor, px("97"), 300),
            Some((Reason::LargeMove, None))
        );
        assert_eq!(
            levels.check(anchor, px("103"), 300),
            Some((Reason::LargeMove, None))
        );
        row.asset_type = "option".into();
        assert!(Levels::parse(&row, anchor).is_none());
    }

    #[test]
    fn rejects_stale_future_daily_missing_and_mismatched_quotes() {
        let now = time("2026-12-21T15:00:00Z");
        let quote = json!({"symbol":"BRK-B","source":"broker","as_of_utc":"2026-12-21T14:59:30Z","price":"100.01"});
        assert!(observation("BRK.B", &quote, now, 30).is_some());
        assert!(observation("BRK.B", &quote, now, 29).is_none());
        assert!(observation("QQQ", &quote, now, 30).is_none());
        for (key, v) in [
            ("source", json!("daily_parquet")),
            ("source", json!("missing")),
            ("price", json!(-1)),
            ("is_synthetic", json!(true)),
            ("as_of_utc", json!("2026-12-21T15:00:01Z")),
            ("as_of_utc", Value::Null),
        ] {
            let mut q = quote.clone();
            q[key] = v;
            assert!(observation("BRK.B", &q, now, 30).is_none());
        }
    }

    #[test]
    fn each_quote_batch_wakes_once_with_session_and_membership_checks() {
        let now = time("2026-12-21T15:00:00Z");
        let mut watcher = Watcher::default();
        let entries = ["QQQ", "SPY"]
            .into_iter()
            .map(|symbol| {
                (
                    symbol.to_owned(),
                    Entry {
                        decision_price: Some(px("100")),
                        start: Some(Observation {
                            source: "broker".into(),
                            price: px("100"),
                            at: now,
                        }),
                        local: symbol == "SPY",
                        watched: true,
                        levels: Levels::default(),
                    },
                )
            })
            .collect();
        let plan = Baseline {
            entries,
            age: 30,
            bps: 300,
            interval: Duration::from_secs(30),
            captured: now,
        };
        let scope = plan.arm(&[], ScheduleMode::Hours23_5, false).unwrap();
        let mut quotes = BTreeMap::from([
            (
                "SPY".into(),
                json!({"source":"broker","price":"103","as_of_utc":"2026-12-21T15:00:01Z"}),
            ),
            (
                "QQQ".into(),
                json!({"source":"broker","price":"95","as_of_utc":"2026-12-21T15:00:01Z"}),
            ),
        ]);
        let later = now + chrono::Duration::seconds(3);
        assert!(!scope.active(time("2026-12-21T21:30:00Z")));
        assert!(!scope.active(time("2026-12-22T15:00:00Z")));
        assert!(scope.hits(&quotes, now).is_empty());
        let (hits, usable) = scope.scan(&quotes, later);
        assert_eq!(usable, quotes.len());
        assert_eq!(hits.len(), 2);
        assert!(scope.needs_watchlist(&hits[0]));
        assert!(!scope.needs_watchlist(&hits[1]));
        assert_eq!(scope.confirm(&quotes, later, &BTreeSet::new()).len(), 1);
        assert_eq!(
            scope
                .confirm(&quotes, later, &BTreeSet::from(["QQQ".into()]))
                .len(),
            2
        );
        quotes.get_mut("QQQ").unwrap()["as_of_utc"] = json!(now);
        assert_eq!(scope.hits(&quotes, later).len(), 1);
        assert!(watcher.ready(now));
        watcher.last = Some(now);
        assert!(!watcher.ready(later));
        assert!(watcher.ready(now + COOLDOWN));
    }
    #[test]
    fn missing_benchmark_quote_arms_only_after_a_fresh_non_triggering_baseline() {
        let now = time("2026-12-21T15:00:00Z");
        let entry = Entry {
            decision_price: None,
            start: None,
            local: false,
            watched: false,
            levels: Levels::default(),
        };
        let plan = Baseline {
            captured: now,
            age: 30,
            bps: 300,
            interval: Duration::from_secs(15),
            entries: BTreeMap::from([("SPY".to_owned(), entry)]),
        };
        let mut scope = plan.arm(&[], ScheduleMode::Hours23_5, false).unwrap();
        for (second, price, count) in [(0, "50", 0), (1, "100", 0), (2, "102.99", 0), (3, "103", 1)]
        {
            let at = now + chrono::Duration::seconds(second);
            let quotes = BTreeMap::from([(
                "SPY".into(),
                json!({"source":"broker","price":price,"as_of_utc":at}),
            )]);
            scope.establish_missing_baselines(&quotes, at);
            let hits = scope.confirm(&quotes, at, &BTreeSet::new());
            assert_eq!(hits.len(), count);
            if count > 0 {
                assert_eq!(hits[0].baseline, px("100"));
                assert_eq!(hits[0].reason, Reason::LargeMove);
            }
        }
    }

    #[test]
    fn held_large_move_skips_watchlist_and_unconfirmed_round_sets_cooldown() {
        let now = time("2026-12-21T15:00:00Z");
        let entries = [("AAPL", true), ("QQQ", false)]
            .into_iter()
            .map(|(symbol, is_held)| {
                (
                    symbol.to_owned(),
                    Entry {
                        decision_price: Some(px("100")),
                        start: Some(Observation {
                            source: "broker".into(),
                            price: px("100"),
                            at: now,
                        }),
                        watched: true,
                        local: false,
                        levels: Levels {
                            held: is_held,
                            ..Levels::default()
                        },
                    },
                )
            })
            .collect();
        let baseline = Baseline {
            entries,
            age: 300,
            bps: 300,
            interval: Duration::from_secs(15),
            captured: now,
        };
        // Include a review_above row for AAPL to verify arm() preserves levels.held.
        let row: Investment = serde_json::from_value(json!({
            "asset_type": "equity",
            "symbol": "AAPL",
            "key_metrics": [{"label": "review_above", "value": "120"}]
        }))
        .unwrap();
        let scope = baseline.arm(&[row], ScheduleMode::Legacy16h, false).unwrap();

        let later = now + chrono::Duration::seconds(10);
        let moved = BTreeMap::from([
            (
                "AAPL".into(),
                json!({"source": "broker", "price": "105", "as_of_utc": later.to_rfc3339()}),
            ),
            (
                "QQQ".into(),
                json!({"source": "broker", "price": "105", "as_of_utc": later.to_rfc3339()}),
            ),
        ]);
        let (hits, _) = scope.scan(&moved, later);
        let aapl_hit = hits.iter().find(|h| h.symbol == "AAPL").unwrap();
        let qqq_hit = hits.iter().find(|h| h.symbol == "QQQ").unwrap();
        assert_eq!(aapl_hit.reason, Reason::LargeMove);
        assert!(
            !scope.needs_watchlist(aapl_hit),
            "held LargeMove must not require remote watchlist"
        );
        assert!(
            scope.needs_watchlist(qqq_hit),
            "non-held remote-watched LargeMove still requires watchlist"
        );

        let mut watcher = Watcher::default();
        assert!(watcher.ready(later));
        watcher.finish_confirm_round(&[], 1, later);
        assert!(!watcher.ready(later + chrono::Duration::seconds(15)));
        assert!(watcher.ready(later + COOLDOWN));
    }

    #[test]
    fn observation_rejects_wide_spread_phantom_quotes_and_watcher_enforces_per_symbol_large_move_cooldown() {
        let now = Utc::now();
        let wide = json!({
            "symbol": "TENB",
            "price": 59.50,
            "bid": 55.50,
            "ask": 63.50,
            "source": "alpaca_iex",
            "as_of_utc": now.to_rfc3339()
        });
        assert!(
            observation("TENB", &wide, now, 300).is_none(),
            "13.4% phantom spread quote must be rejected from price review observations"
        );

        let tight = json!({
            "symbol": "TENB",
            "price": 59.50,
            "bid": 59.45,
            "ask": 59.55,
            "source": "yahoo_v8_live",
            "as_of_utc": now.to_rfc3339()
        });
        assert!(
            observation("TENB", &tight, now, 300).is_some(),
            "0.17% tight spread quote must be accepted"
        );

        let mut w = Watcher::default();
        let hit = Hit {
            symbol: "DRI".into(),
            reason: Reason::LargeMove,
            baseline: Price::from_str_exact("245.50").unwrap(),
            level: None,
            observed: Price::from_str_exact("253.78").unwrap(),
            as_of_utc: now,
        };
        w.finish_confirm_round(std::slice::from_ref(&hit), 1, now);
        assert!(
            w.filter_symbol_cooldowns(vec![hit.clone()], now + chrono::Duration::minutes(5))
                .is_empty(),
            "repeated LargeMove within 15m must be suppressed"
        );
        assert_eq!(
            w.filter_symbol_cooldowns(vec![hit], now + chrono::Duration::minutes(16))
                .len(),
            1,
            "LargeMove after 15m cooldown must be permitted"
        );
    }
}

#[cfg(test)]
mod integrity_tests;
