use crate::adapters::agent_swarm::{
    AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness, DEFAULT_CODEX_SWARM_ENDPOINT,
};
use crate::adapters::codex::{has_codex_credentials_from_env, CodexCliAdapter};
use crate::adapters::deterministic::DeterministicAdapter;
use crate::adapters::openai::{validate_openai_base_url, OpenAiCompatibleAdapter};
use crate::adapters::{CycleContext, DecisionAdapter};
use crate::broker::LiveQuote;
use crate::config::{RiskOverrides, UploadPolicy, DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL};
use crate::decimal::{DecimalValue, FixedDecimal};
use crate::dexter::verify_execution_grounding;
use crate::permission::{is_xnys_trading_day, xnys_early_close_time_et};
use crate::quantvibe_client::{QuantVibeClient, QuantVibeClientError};
use crate::regime_policy::{evaluate_regime_guidance, MarketCycleSnapshot};
use crate::risk::{
    evaluate_for_mandate, AccountSnapshot, AssetType, OrderIntent, OrderSide,
    PositionIntentKind, PositionSnapshot, RejectedOrder, RiskEvalContext, RiskPolicy,
};
use crate::symbols::canonicalize_symbol;
use crate::templates::{get_bundled_template, parse_template_markdown, ParsedTemplate};
use crate::wire::GroundTruthPackProto;
use anyhow::{bail, Context, Result};
use chrono::{
    DateTime, Duration as ChronoDuration, NaiveDate, NaiveTime, SecondsFormat, TimeZone, Utc,
};
use chrono_tz::America::New_York;
use clap::Args;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Debug, Args, Clone)]
pub struct ReplayArgs {
    #[arg(long = "api-base", visible_alias = "platform-url")]
    pub api_base: Option<String>,
    #[arg(long)]
    pub dates: String,
    #[arg(long)]
    pub symbols: String,
    #[arg(long)]
    pub template: String,
    #[arg(long)]
    pub baseline_template: Option<String>,
    #[arg(long, default_value = "openai_compatible")]
    pub adapter: String,
    #[arg(long)]
    pub openai_base_url: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long, default_value_t = 5)]
    pub horizon_days: usize,
    #[arg(long, default_value = "100000")]
    pub starting_cash: String,
    /// Evaluate Stage A regime/risk rules using live-environment defaults (`is_live = true`)
    #[arg(long, default_value_t = false)]
    pub live: bool,
    /// Optional comma-separated inverse ETF symbol overrides supplementing `/api/v1/symbols/search`
    #[arg(long)]
    pub inverse_etfs: Option<String>,
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayAdapterKind {
    OpenAiCompatible,
    Codex,
    AgentSwarm,
    Deterministic,
}

impl ReplayAdapterKind {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "openai" | "openai_compatible" => Ok(Self::OpenAiCompatible),
            "codex" | "codex_cli" => Ok(Self::Codex),
            "agent_swarm" => Ok(Self::AgentSwarm),
            "deterministic" => Ok(Self::Deterministic),
            other => bail!("unsupported replay adapter `{other}`"),
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "openai_compatible",
            Self::Codex => "codex",
            Self::AgentSwarm => "agent_swarm",
            Self::Deterministic => "deterministic",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayStatus {
    Completed,
    NeedsKey,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CausalBar {
    pub date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayOrderOutcome {
    pub date: String,
    pub symbol: String,
    pub side: String,
    pub quantity: f64,
    pub limit_price: Option<f64>,
    pub stop_loss_price: Option<f64>,
    pub take_profit_price: Option<f64>,
    pub status: String,
    pub fill_date: Option<String>,
    pub entry_price: Option<f64>,
    pub exit_date: Option<String>,
    pub exit_price: Option<f64>,
    pub pnl_usd: f64,
    pub return_pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayDayOutcome {
    pub date: String,
    pub phase: Option<String>,
    pub bear_continuation_prob_pct: Option<f64>,
    pub proposed_orders: usize,
    pub accepted_orders: usize,
    pub rejected_orders: usize,
    pub rejections_by_code: BTreeMap<String, usize>,
    pub grounding_passed: bool,
    pub grounding_score: f64,
    pub latency_ms: u64,
    pub ending_equity_usd: f64,
    pub orders: Vec<ReplayOrderOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TemplateReplaySummary {
    pub template_spec: String,
    pub template_slug: String,
    pub template_version: String,
    pub starting_cash_usd: f64,
    pub ending_equity_usd: f64,
    pub total_pnl_usd: f64,
    pub total_return_pct: f64,
    pub max_drawdown_pct: f64,
    pub proposed_orders: usize,
    pub accepted_orders: usize,
    pub rejected_orders: usize,
    pub rejections_by_code: BTreeMap<String, usize>,
    pub filled_trades: usize,
    pub limit_misses: usize,
    pub wins: usize,
    pub causal_win_rate: Option<f64>,
    pub grounding_pass_rate: f64,
    pub avg_latency_ms: f64,
    pub phase_order_counts: BTreeMap<String, usize>,
    pub days: Vec<ReplayDayOutcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub status: ReplayStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub adapter: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub dates: Vec<String>,
    pub symbols: Vec<String>,
    pub horizon_days: usize,
    pub platform_requests: usize,
    pub llm_requests: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline: Option<TemplateReplaySummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate: Option<TemplateReplaySummary>,
}

#[derive(Debug, Clone)]
pub struct ReplayConfig {
    pub api_base_url: String,
    pub api_key: Option<String>,
    pub dates: Vec<String>,
    pub symbols: Vec<String>,
    pub template_spec: String,
    pub baseline_template_spec: Option<String>,
    pub adapter: ReplayAdapterKind,
    pub openai_base_url: Option<String>,
    pub model: Option<String>,
    pub horizon_days: usize,
    pub starting_cash_usd: FixedDecimal,
    pub is_live: bool,
    pub inverse_etfs: BTreeSet<String>,
    pub env_vars: Vec<(String, String)>,
}

pub fn parse_replay_dates(raw: &str) -> Result<Vec<String>> {
    let mut out = BTreeSet::new();
    for token in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((a, b)) = token.split_once("..") {
            let start = NaiveDate::parse_from_str(a.trim(), "%Y-%m-%d").with_context(|| format!("invalid start date `{a}`"))?;
            let end = NaiveDate::parse_from_str(b.trim(), "%Y-%m-%d").with_context(|| format!("invalid end date `{b}`"))?;
            if end < start { bail!("date range `{token}` ends before it starts"); }
            let mut cur = start;
            while cur <= end {
                if is_xnys_trading_day(cur) {
                    out.insert(cur.format("%Y-%m-%d").to_string());
                }
                cur += ChronoDuration::days(1);
            }
        } else {
            let d = NaiveDate::parse_from_str(token, "%Y-%m-%d").with_context(|| format!("invalid replay date `{token}`"))?;
            if is_xnys_trading_day(d) {
                out.insert(d.format("%Y-%m-%d").to_string());
            }
        }
    }
    if out.is_empty() { bail!("--dates must specify at least one XNYS trading day (YYYY-MM-DD)"); }
    Ok(out.into_iter().collect())
}

fn ny_close_utc(date: NaiveDate) -> Result<DateTime<Utc>> {
    let close_et = xnys_early_close_time_et(date)
        .unwrap_or_else(|| NaiveTime::from_hms_opt(16, 0, 0).expect("valid close time"));
    let local = New_York
        .from_local_datetime(&date.and_time(close_et))
        .earliest()
        .with_context(|| format!("failed resolving NY close time for {date}"))?;
    Ok(local.with_timezone(&Utc))
}

pub fn next_calendar_day(date_ymd: &str) -> Result<String> {
    let d = NaiveDate::parse_from_str(date_ymd, "%Y-%m-%d").with_context(|| format!("invalid date `{date_ymd}`"))?;
    Ok((d + ChronoDuration::days(1)).format("%Y-%m-%d").to_string())
}

fn resolve_template_spec(spec: &str) -> Result<ParsedTemplate> {
    let trimmed = spec.trim();
    let path = Path::new(trimmed);
    if path.is_file() {
        let raw = fs::read_to_string(path).with_context(|| format!("failed reading template {}", path.display()))?;
        return parse_template_markdown(&raw).with_context(|| format!("failed parsing template {}", path.display()));
    }
    if trimmed.ends_with(".md") || trimmed.contains('/') || trimmed.contains('\\') {
        bail!("template file `{trimmed}` does not exist");
    }
    let slug = crate::config::AgentConfig::normalize_template_slug(trimmed);
    get_bundled_template(&slug).ok_or_else(|| anyhow::anyhow!("unknown template `{trimmed}`"))
}

fn env_opt(env_vars: &[(String, String)], key: &str) -> Option<String> {
    env_vars.iter().find(|(k, _)| k == key).map(|(_, v)| v.trim().to_string()).filter(|s| !s.is_empty())
}

pub fn check_replay_credentials(adapter: ReplayAdapterKind, env_vars: &[(String, String)]) -> Option<String> {
    match adapter {
        ReplayAdapterKind::Deterministic => None,
        ReplayAdapterKind::OpenAiCompatible => env_opt(env_vars, "OPENAI_API_KEY").is_none().then(|| "OPENAI_API_KEY is not configured for openai_compatible replay".into()),
        ReplayAdapterKind::Codex => (!has_codex_credentials_from_env(env_vars)).then(|| "neither OPENAI_API_KEY nor host Codex auth.json is configured for codex replay".into()),
        ReplayAdapterKind::AgentSwarm => (env_opt(env_vars, "QUANTVIBE_SWARM_TOKEN").is_none()
            && env_opt(env_vars, "AGENT_SWARM_TOKEN").is_none()
            && env_opt(env_vars, "OPENAI_API_KEY").is_none())
            .then(|| "missing swarm/OpenAI credentials for agent_swarm replay".into()),
    }
}

fn build_adapter(cfg: &ReplayConfig) -> Result<Box<dyn DecisionAdapter>> {
    let model = cfg.model.clone().or_else(|| env_opt(&cfg.env_vars, "OPENAI_MODEL")).unwrap_or_else(|| DEFAULT_OPENAI_MODEL.into());
    let base_url = cfg.openai_base_url.clone().or_else(|| env_opt(&cfg.env_vars, "OPENAI_BASE_URL"));
    if let Some(ref u) = base_url { let _ = validate_openai_base_url(u)?; }
    match cfg.adapter {
        ReplayAdapterKind::Deterministic => Ok(Box::new(DeterministicAdapter::new())),
        ReplayAdapterKind::OpenAiCompatible => {
            let key = env_opt(&cfg.env_vars, "OPENAI_API_KEY").context("OPENAI_API_KEY required")?;
            Ok(Box::new(OpenAiCompatibleAdapter::new(base_url.unwrap_or_else(|| DEFAULT_OPENAI_BASE_URL.into()), model, key)?))
        }
        ReplayAdapterKind::Codex => {
            let mut a = CodexCliAdapter::new(None, Some(model)).without_mcp().with_env_overrides(cfg.env_vars.clone());
            if let Some(u) = base_url { a = a.with_openai_base_url(u); }
            Ok(Box::new(a))
        }
        ReplayAdapterKind::AgentSwarm => {
            let ep = env_opt(&cfg.env_vars, "QUANTVIBE_SWARM_ENDPOINT").unwrap_or_else(|| DEFAULT_CODEX_SWARM_ENDPOINT.into());
            let tok = env_opt(&cfg.env_vars, "QUANTVIBE_SWARM_TOKEN").or_else(|| env_opt(&cfg.env_vars, "AGENT_SWARM_TOKEN"));
            Ok(Box::new(
                AgentSwarmAdapter::new(SwarmAdapterMode::Swarm, ep, SwarmHarness::Codex, Some(model), tok)?
                    .with_agent_ai_api_key(env_opt(&cfg.env_vars, "OPENAI_API_KEY"))
                    .without_quantvibe_endpoints().with_env_overrides(cfg.env_vars.clone()),
            ))
        }
    }
}

fn parse_num_or_dv(v: Option<&Value>) -> Option<f64> {
    let val = v?;
    if let Some(f) = val.as_f64().filter(|x| x.is_finite()) { return Some(f); }
    if let Ok(dv) = serde_json::from_value::<DecimalValue>(val.clone()) {
        let f = dv.to_f64();
        return f.is_finite().then_some(f);
    }
    val.as_str().and_then(|s| s.trim().parse::<f64>().ok()).filter(|x| x.is_finite())
}

fn parse_bar_date(b: &Value) -> Option<String> {
    if let Some(sd) = b.get("sessionDate").or_else(|| b.get("session_date")) {
        let year = i32::try_from(sd.get("year")?.as_i64()?).ok()?;
        let month = u32::try_from(sd.get("month")?.as_i64()?).ok()?;
        let day = u32::try_from(sd.get("day")?.as_i64()?).ok()?;
        if !(1..=9999).contains(&year) {
            return None;
        }
        let date = NaiveDate::from_ymd_opt(year, month, day)?;
        return Some(date.format("%Y-%m-%d").to_string());
    }
    b.get("date").and_then(Value::as_str).map(|s| s.trim().chars().take(10).collect::<String>())
        .filter(|s| s.len() == 10 && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok())
}

pub fn parse_ohlcv_bars(payload: &Value, max_date_inclusive: Option<&str>) -> Vec<CausalBar> {
    let Some(items) = payload.get("series").and_then(|s| s.get("bars")).and_then(Value::as_array)
        .or_else(|| payload.get("bars").and_then(Value::as_array)) else { return Vec::new(); };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(date) = parse_bar_date(item) else { continue; };
        if max_date_inclusive.is_some_and(|c| date.as_str() > c) { continue; }
        let (Some(open), Some(high), Some(low), Some(close)) = (
            parse_num_or_dv(item.get("open")), parse_num_or_dv(item.get("high")),
            parse_num_or_dv(item.get("low")), parse_num_or_dv(item.get("close")),
        ) else { continue; };
        if close <= 0.0 || open <= 0.0 { continue; }
        out.push(CausalBar { date, open, high, low, close, volume: parse_num_or_dv(item.get("volume")) });
    }
    out.sort_by(|a, b| a.date.cmp(&b.date));
    out
}

fn extract_symbol_metadata_from_search(payload: &Value, sym: &str) -> Option<(bool, Option<f64>)> {
    let items = payload.get("results").and_then(Value::as_array)?;
    let entry = items.iter().find(|item| {
        item.get("symbol")
            .and_then(Value::as_str)
            .map(canonicalize_symbol)
            .as_deref()
            == Some(sym)
    })?;
    let asset_class = entry
        .get("asset_class")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let lev = entry
        .get("leverage_multiple")
        .and_then(Value::as_f64)
        .filter(|x| x.is_finite());
    let is_inv = asset_class == "inverse_etf" || lev.is_some_and(|l| l < 0.0);
    Some((is_inv, lev))
}

fn round4(v: f64) -> f64 { (v * 10_000.0).round() / 10_000.0 }

pub fn build_causal_ground_truth(sym: &str, date_t: &str, bars_le_t: &[CausalBar], inv_meta: Option<(bool, Option<f64>)>) -> Result<(GroundTruthPackProto, Value, LiveQuote)> {
    for b in bars_le_t {
        if b.date.as_str() > date_t { bail!("causality violation for {sym}: bar {} exceeds {date_t}", b.date); }
    }
    let last = bars_le_t.last().ok_or_else(|| anyhow::anyhow!("no completed bars <= {date_t} for {sym}"))?;
    let mut metrics = BTreeMap::new();
    for (k, v) in [("spot_price", last.close), ("open", last.open), ("high", last.high), ("low", last.low), ("close", last.close)] {
        metrics.insert(k.to_string(), round4(v));
    }
    if let Some(v) = last.volume { metrics.insert("volume".into(), round4(v)); }
    let n = bars_le_t.len();
    for (label, lag) in [("return_1d_pct", 1), ("return_5d_pct", 5), ("return_20d_pct", 20)] {
        if n > lag && bars_le_t[n - 1 - lag].close > 0.0 {
            metrics.insert(label.into(), round4((last.close / bars_le_t[n - 1 - lag].close - 1.0) * 100.0));
        }
    }
    if n >= 20 { metrics.insert("sma_20".into(), round4(bars_le_t[n - 20..].iter().map(|b| b.close).sum::<f64>() / 20.0)); }
    if n >= 50 { metrics.insert("sma_50".into(), round4(bars_le_t[n - 50..].iter().map(|b| b.close).sum::<f64>() / 50.0)); }
    if let Some((is_inv, lev)) = inv_meta {
        metrics.insert("is_inverse_etf".into(), if is_inv { 1.0 } else { 0.0 });
        if let Some(l) = lev { metrics.insert("signed_leverage".into(), l); }
    }
    let nd = NaiveDate::parse_from_str(date_t, "%Y-%m-%d")
        .with_context(|| format!("invalid replay date `{date_t}`"))?;
    let as_of_utc = ny_close_utc(nd)?.to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut card = Map::from_iter([
        ("symbol".into(), json!(sym)), ("as_of_date".into(), json!(last.date)),
        ("bars_count".into(), json!(n)), ("metrics".into(), json!(metrics)),
    ]);
    if let Some((is_inv, lev)) = inv_meta {
        card.insert("is_inverse_etf".into(), json!(is_inv));
        if let Some(l) = lev { card.insert("signed_leverage".into(), json!(l)); }
    }
    let spot_dv = DecimalValue::from_f64_checked(last.close)?;
    let spot_fd = spot_dv.to_fixed()?;
    let gt = GroundTruthPackProto {
        snapshot_id: format!("replay_{sym}_{date_t}"), symbol: sym.to_string(), as_of_utc: as_of_utc.clone(),
        snapshot_sha256: String::new(), spot_price: Some(spot_dv), numeric_ground_truth: metrics,
        decision_card_json: Value::Object(card).to_string(), expires_at_utc: format!("{date_t}T23:59:59Z"),
        hydrated_options: Vec::new(),
    };
    let mut q_obj = json!({ "symbol": sym, "price": last.close, "bid": last.close, "ask": last.close, "as_of_utc": as_of_utc });
    if let Some((is_inv, lev)) = inv_meta {
        q_obj["is_inverse_etf"] = json!(is_inv);
        if let Some(l) = lev { q_obj["signed_leverage"] = json!(l); }
    }
    let lq = LiveQuote { symbol: sym.to_string(), bid_price: Some(spot_fd), ask_price: Some(spot_fd), last_price: Some(spot_fd), timestamp_utc: Some(as_of_utc) };
    Ok((gt, q_obj, lq))
}

pub fn score_accepted_order_causally(order: &OrderIntent, date_t: &str, all_bars: &[CausalBar], horizon_days: usize) -> ReplayOrderOutcome {
    let sym = canonicalize_symbol(&order.symbol);
    let qty = order.quantity.to_f64();
    let mult = if order.asset_type == AssetType::Option { 100.0 } else { 1.0 };
    let (limit, stop_loss, take_profit) = (order.limit_price.map(|d| d.to_f64()), order.stop_loss_price.map(|d| d.to_f64()), order.take_profit_price.map(|d| d.to_f64()));
    let mut out = ReplayOrderOutcome {
        date: date_t.to_string(), symbol: sym, side: order.side.as_wire_str().to_string(),
        quantity: qty, limit_price: limit, stop_loss_price: stop_loss, take_profit_price: take_profit,
        status: String::new(), fill_date: None, entry_price: None, exit_date: None, exit_price: None, pnl_usd: 0.0, return_pct: None,
    };
    if order.asset_type == AssetType::Option {
        out.status = "option_unscored".into();
        return out;
    }
    if matches!(order.position_intent, Some(PositionIntentKind::BuyToClose | PositionIntentKind::SellToClose)) {
        out.status = "closing_ignored".into();
        return out;
    }
    let future: Vec<&CausalBar> = all_bars.iter().filter(|b| b.date.as_str() > date_t).take(horizon_days.max(1)).collect();
    let Some(entry_bar) = future.first().copied() else {
        out.status = "unmatured_horizon".into();
        return out;
    };
    let entry_px = entry_bar.open;
    let is_buy = order.side == OrderSide::Buy;
    if let Some(lim) = limit {
        if (is_buy && entry_px > lim) || (!is_buy && entry_px < lim) {
            out.status = "limit_miss".into();
            return out;
        }
    }
    let last_bar = future.last().copied().unwrap_or(entry_bar);
    let (mut exit_date, mut exit_px, mut exit_status) = (last_bar.date.clone(), last_bar.close, "horizon_close".to_string());
    for bar in &future {
        if is_buy {
            if let Some(sl) = stop_loss.filter(|&s| bar.low <= s) { exit_px = bar.open.min(sl); exit_date = bar.date.clone(); exit_status = "stop_loss".into(); break; }
            if let Some(tp) = take_profit.filter(|&t| bar.high >= t) { exit_px = bar.open.max(tp); exit_date = bar.date.clone(); exit_status = "take_profit".into(); break; }
        } else {
            if let Some(sl) = stop_loss.filter(|&s| bar.high >= s) { exit_px = bar.open.max(sl); exit_date = bar.date.clone(); exit_status = "stop_loss".into(); break; }
            if let Some(tp) = take_profit.filter(|&t| bar.low <= t) { exit_px = bar.open.min(tp); exit_date = bar.date.clone(); exit_status = "take_profit".into(); break; }
        }
    }
    let notional = entry_px * qty * mult;
    let pnl = (if is_buy { 1.0 } else { -1.0 }) * (exit_px - entry_px) * qty * mult;
    out.status = exit_status;
    out.fill_date = Some(entry_bar.date.clone());
    out.entry_price = Some(round4(entry_px));
    out.exit_date = Some(exit_date);
    out.exit_price = Some(round4(exit_px));
    out.pnl_usd = round4(pnl);
    out.return_pct = (notional > 0.0).then(|| round4((pnl / notional) * 100.0));
    out
}

struct DayInputs<'a> {
    date: &'a str, symbols: &'a [String], gt_map: &'a BTreeMap<String, GroundTruthPackProto>,
    gt_vec: &'a [GroundTruthPackProto], quotes_map: &'a BTreeMap<String, Value>,
    live_quotes: &'a BTreeMap<String, LiveQuote>, spot_prices: &'a BTreeMap<String, FixedDecimal>,
    market_cycle: Option<&'a MarketCycleSnapshot>, all_bars_by_sym: &'a BTreeMap<String, Vec<CausalBar>>,
    instrument_inverse_flags: &'a BTreeMap<String, bool>,
}

#[derive(Debug, Clone)]
struct ReplayTradeLot {
    symbol: String,
    signed_qty: f64,
    entry_price: f64,
    /// Causal price known on decision day T (limit price or T close spot) used to lock pending
    /// notional before `fill_date` so future fill prices never leak into earlier sessions.
    reserved_price: f64,
    fill_date: String,
    exit_date: String,
    exit_price: f64,
    pnl_usd: f64,
}

struct PortfolioNavSnapshot {
    positions: Vec<PositionSnapshot>,
    equity_nav: f64,
    free_cash: f64,
    unencumbered_cash: f64,
    gross_exposure: f64,
    unrealized_pnl: f64,
}

fn build_positions_and_nav(
    open_positions: &[ReplayTradeLot],
    pending_entries: &[ReplayTradeLot],
    cash: f64,
    spot_prices: &BTreeMap<String, FixedDecimal>,
) -> Result<PortfolioNavSnapshot> {
    // Aggregate long and short lots separately per symbol so opposite-side open lots with
    // distinct exit dates never negate signed cost basis or misreport unrealized PnL.
    let mut agg: BTreeMap<(String, bool), (f64, f64)> = BTreeMap::new();
    for lot in open_positions {
        let abs_qty = lot.signed_qty.abs();
        if abs_qty <= 1e-9 { continue; }
        let is_short = lot.signed_qty < 0.0;
        let entry = agg.entry((lot.symbol.clone(), is_short)).or_insert((0.0, 0.0));
        entry.0 += abs_qty;
        entry.1 += abs_qty * lot.entry_price;
    }
    let mut positions = Vec::new();
    let (mut net_mv, mut gross_mv, mut total_unrl) = (0.0_f64, 0.0_f64, 0.0_f64);
    for ((sym, is_short), (abs_qty, abs_cost)) in agg {
        if abs_qty <= 1e-9 { continue; }
        let qty = if is_short { -abs_qty } else { abs_qty };
        let avg_cost = abs_cost / abs_qty;
        let mark = spot_prices.get(&sym).map(|d| d.to_f64()).unwrap_or(avg_cost);
        let mv = qty * mark;
        let unrl = (mark - avg_cost) * qty;
        net_mv += mv;
        gross_mv += mv.abs();
        total_unrl += unrl;
        positions.push(PositionSnapshot {
            symbol: sym, asset_type: AssetType::Equity,
            quantity: FixedDecimal::from_f64_checked(round4(qty))?,
            avg_cost: FixedDecimal::from_f64_checked(round4(avg_cost))?,
            mark_price: FixedDecimal::from_f64_checked(round4(mark))?,
            market_value: FixedDecimal::from_f64_checked(round4(mv))?,
            unrealized_pnl: FixedDecimal::from_f64_checked(round4(unrl))?,
            option_type: None, strike: None, expiration: None,
        });
    }
    let equity_nav = (cash + net_mv).max(0.0);
    let free_cash = (equity_nav - gross_mv).max(0.0);
    let pending_locked: f64 = pending_entries.iter().map(|t| t.signed_qty.abs() * t.reserved_price).sum();
    Ok(PortfolioNavSnapshot {
        positions,
        equity_nav,
        free_cash,
        unencumbered_cash: (free_cash - pending_locked).max(0.0),
        gross_exposure: gross_mv + pending_locked,
        unrealized_pnl: total_unrl,
    })
}

fn remaining_buying_power(allow_margin: bool, equity_nav: f64, gross_exposure: f64, unencumbered_cash: f64) -> f64 {
    if allow_margin {
        (2.0 * equity_nav - gross_exposure).max(0.0)
    } else {
        unencumbered_cash
    }
}

async fn replay_template(spec: &str, tpl: &ParsedTemplate, adapter: &dyn DecisionAdapter, cfg: &ReplayConfig, day_inputs: &[DayInputs<'_>], llm_requests: &mut usize) -> Result<TemplateReplaySummary> {
    let risk_policy = RiskPolicy::from_template_and_overrides_with_env(&tpl.risk_profile, &RiskOverrides::default(), cfg.is_live)?;
    let start_cash = cfg.starting_cash_usd.to_f64();
    let (mut cash, mut realized_pnl, mut prev_equity, mut peak, mut max_dd) = (start_cash, 0.0_f64, start_cash, start_cash, 0.0_f64);
    let (mut proposed_total, mut accepted_total, mut rejected_total, mut filled_trades, mut limit_misses, mut wins, mut ground_passes) = (0, 0, 0, 0, 0, 0, 0);
    let mut total_latency_ms = 0u64;
    let (mut rej_by_code, mut phase_orders) = (BTreeMap::new(), BTreeMap::new());
    let (mut pending_entries, mut open_positions): (Vec<ReplayTradeLot>, Vec<ReplayTradeLot>) = (Vec::new(), Vec::new());
    let mut days_out = Vec::with_capacity(day_inputs.len());

    for d in day_inputs {
        let mut still_pending = Vec::with_capacity(pending_entries.len());
        for lot in pending_entries.drain(..) {
            if lot.fill_date.as_str() <= d.date { cash -= lot.signed_qty * lot.entry_price; open_positions.push(lot); } else { still_pending.push(lot); }
        }
        pending_entries = still_pending;
        let mut still_open = Vec::with_capacity(open_positions.len());
        for lot in open_positions.drain(..) {
            if lot.exit_date.as_str() <= d.date { cash += lot.signed_qty * lot.exit_price; realized_pnl += lot.pnl_usd; } else { still_open.push(lot); }
        }
        open_positions = still_open;

        let nav = build_positions_and_nav(&open_positions, &pending_entries, cash, d.spot_prices)?;
        let (equity_nav, free_cash, unencumbered_cash, unrl_pnl) = (nav.equity_nav, nav.free_cash, nav.unencumbered_cash, nav.unrealized_pnl);
        peak = peak.max(equity_nav);
        if peak > 0.0 { max_dd = max_dd.max(((peak - equity_nav) / peak) * 100.0); }
        let bp_val = remaining_buying_power(risk_policy.allow_margin, equity_nav, nav.gross_exposure, unencumbered_cash);
        let guidance = evaluate_regime_guidance(&risk_policy.regime_policy, d.market_cycle);
        let nd = NaiveDate::parse_from_str(d.date, "%Y-%m-%d")?;
        let t_utc = ny_close_utc(nd)?;
        let as_of_utc = t_utc.to_rfc3339_opts(SecondsFormat::Secs, true);
        let account = AccountSnapshot {
            as_of_utc, equity_nav: FixedDecimal::from_f64_checked(round4(equity_nav))?,
            cash: FixedDecimal::from_f64_checked(round4(free_cash))?, buying_power: FixedDecimal::from_f64_checked(round4(bp_val))?,
            realized_pnl: FixedDecimal::from_f64_checked(round4(realized_pnl))?, unrealized_pnl: FixedDecimal::from_f64_checked(round4(unrl_pnl))?,
            last_equity: FixedDecimal::from_f64_checked(round4(prev_equity))?,
            non_marginable_buying_power: Some(FixedDecimal::from_f64_checked(round4(unencumbered_cash))?),
            positions: nav.positions, ..Default::default()
        };
        prev_equity = equity_nav;
        let ctx = CycleContext {
            run_id: format!("replay_{}_{}", tpl.slug, d.date), agent_id: format!("replay-{}", tpl.slug),
            template: tpl.clone(), account: account.clone(), open_orders: Vec::new(),
            quotes: d.quotes_map.clone(), ground_truth: d.gt_map.clone(), desk_cards: BTreeMap::new(),
            symbols: d.symbols.to_vec(), benchmark_symbol: crate::config::DEFAULT_BENCHMARK_SYMBOL.into(), risk_policy: risk_policy.clone(),
            market_session: None, permission_summary: None, permission_feedback: Vec::new(),
            unprotected_holdings: Vec::new(), wash_sale_cooldowns: Vec::new(), same_session_closed: Vec::new(),
            watched_symbols: d.symbols.to_vec(), strategy_pool_items: Vec::new(), option_chains: BTreeMap::new(),
            news_review: Vec::new(),
            price_review: None,
            market_cycle: d.market_cycle.cloned(), effective_regime_guidance: Some(guidance),
        };
        let t0 = Instant::now();
        let decision = adapter.decide(&crate::mandate::decision_view(&ctx)).await?;
        let latency_ms = t0.elapsed().as_millis() as u64;
        *llm_requests += 1;
        total_latency_ms += latency_ms;

        let eval_ctx = RiskEvalContext {
            now_utc: t_utc, is_live: cfg.is_live, live_quotes: d.live_quotes, market_cycle: d.market_cycle,
            quotes: Some(d.quotes_map), ground_truth: Some(d.gt_map), instrument_inverse_flags: d.instrument_inverse_flags, ..Default::default()
        };
        let n_proposed = decision.orders.len();
        let mut eval = evaluate_for_mandate(&risk_policy, &account, d.spot_prices, decision.orders, &eval_ctx, crate::mandate::Mandate::from_slug(&tpl.slug));
        let traded: Vec<String> = eval.approved.iter().map(|o| canonicalize_symbol(&o.symbol)).collect::<BTreeSet<_>>().into_iter().collect();
        let dexter = verify_execution_grounding(&decision.cited_metrics, d.gt_vec, &traded, &decision.run_analysis.reviewed_investments, t_utc);
        if dexter.passed {
            ground_passes += 1;
        } else if !eval.approved.is_empty() {
            let detail = dexter
                .mismatches
                .first()
                .map(|m| m.reason.clone())
                .unwrap_or_else(|| {
                    format!(
                        "numerical grounding error {:.4}% exceeded 1.0% threshold",
                        dexter.max_rel_error_pct
                    )
                });
            for order in eval.approved.drain(..) {
                eval.rejected.push(RejectedOrder {
                    order,
                    code: "DEXTER_GROUNDING_FAILED".to_string(),
                    reason: detail.clone(),
                });
            }
        }
        let phase_lbl = d.market_cycle.and_then(|mc| mc.phase).map(|p| p.as_str().to_string());
        *phase_orders.entry(phase_lbl.clone().unwrap_or_else(|| "UNKNOWN".into())).or_default() += eval.approved.len();

        let mut day_rej: BTreeMap<String, usize> = BTreeMap::new();
        for r in &eval.rejected { *day_rej.entry(r.code.clone()).or_default() += 1; *rej_by_code.entry(r.code.clone()).or_default() += 1; }
        let mut order_outcomes = Vec::with_capacity(eval.approved.len());
        for o in &eval.approved {
            let sym = canonicalize_symbol(&o.symbol);
            let bars = d.all_bars_by_sym.get(&sym).map(Vec::as_slice).unwrap_or(&[]);
            let out = score_accepted_order_causally(o, d.date, bars, cfg.horizon_days);
            if matches!(out.status.as_str(), "stop_loss" | "take_profit" | "horizon_close") {
                if let (Some(fill_d), Some(ep), Some(exit_d), Some(xp)) = (out.fill_date.clone(), out.entry_price, out.exit_date.clone(), out.exit_price) {
                    filled_trades += 1;
                    if out.pnl_usd > 0.0 { wins += 1; }
                    let s_qty = if o.side == OrderSide::Buy { out.quantity } else { -out.quantity };
                    let reserved_price = o
                        .limit_price
                        .map(|p| p.to_f64())
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .or_else(|| d.spot_prices.get(&sym).map(|p| p.to_f64()).filter(|p| p.is_finite() && *p > 0.0))
                        .unwrap_or(0.0);
                    pending_entries.push(ReplayTradeLot { symbol: sym, signed_qty: s_qty, entry_price: ep, reserved_price, fill_date: fill_d, exit_date: exit_d, exit_price: xp, pnl_usd: out.pnl_usd });
                }
            } else if out.status == "limit_miss" { limit_misses += 1; }
            order_outcomes.push(out);
        }
        proposed_total += n_proposed; accepted_total += eval.approved.len(); rejected_total += eval.rejected.len();
        days_out.push(ReplayDayOutcome {
            date: d.date.to_string(), phase: phase_lbl,
            bear_continuation_prob_pct: d.market_cycle.and_then(|m| m.bear_continuation_prob_pct.map(|v| v.to_f64())),
            proposed_orders: n_proposed, accepted_orders: eval.approved.len(), rejected_orders: eval.rejected.len(),
            rejections_by_code: day_rej, grounding_passed: dexter.passed, grounding_score: dexter.grounding_score,
            latency_ms, ending_equity_usd: round4(equity_nav), orders: order_outcomes,
        });
    }
    for lot in pending_entries.drain(..) { cash -= lot.signed_qty * lot.entry_price; open_positions.push(lot); }
    for lot in open_positions.drain(..) { cash += lot.signed_qty * lot.exit_price; }
    let final_equity = cash.max(0.0);
    peak = peak.max(final_equity);
    if peak > 0.0 { max_dd = max_dd.max(((peak - final_equity) / peak) * 100.0); }
    let n_days = days_out.len().max(1) as f64;
    let total_pnl = final_equity - start_cash;
    Ok(TemplateReplaySummary {
        template_spec: spec.to_string(), template_slug: tpl.slug.clone(), template_version: tpl.version.clone(),
        starting_cash_usd: round4(start_cash), ending_equity_usd: round4(final_equity), total_pnl_usd: round4(total_pnl),
        total_return_pct: if start_cash > 0.0 { round4((total_pnl / start_cash) * 100.0) } else { 0.0 },
        max_drawdown_pct: round4(max_dd), proposed_orders: proposed_total, accepted_orders: accepted_total,
        rejected_orders: rejected_total, rejections_by_code: rej_by_code, filled_trades, limit_misses, wins,
        causal_win_rate: (filled_trades > 0).then(|| round4((wins as f64 / filled_trades as f64) * 100.0)),
        grounding_pass_rate: round4((ground_passes as f64 / n_days) * 100.0),
        avg_latency_ms: round4(total_latency_ms as f64 / n_days), phase_order_counts: phase_orders, days: days_out,
    })
}

fn response_has_more(raw: &Value) -> bool {
    raw.get("hasMore")
        .and_then(Value::as_bool)
        .or_else(|| raw.get("has_more").and_then(Value::as_bool))
        .unwrap_or(false)
}

async fn fetch_ohlcv_range(client: &QuantVibeClient, sym: &str, warmup_start: &str, scoring_cutoff: &str, platform_requests: &mut usize) -> Result<Vec<CausalBar>> {
    const PAGE_BARS: u32 = 500;
    const MAX_PAGES: usize = 40;
    let mut by_date: BTreeMap<String, CausalBar> = BTreeMap::new();
    let mut cursor = Some(scoring_cutoff.to_string());
    for _ in 0..MAX_PAGES {
        let raw = client.get_ohlcv(sym, cursor.as_deref(), Some(PAGE_BARS)).await.with_context(|| format!("failed fetching OHLCV for {sym}"))?;
        *platform_requests += 1;
        let has_more = response_has_more(&raw);
        let bars = parse_ohlcv_bars(&raw, None);
        let Some(earliest) = bars.first().map(|b| b.date.clone()) else { break; };
        for b in bars {
            if b.date.as_str() < scoring_cutoff { by_date.insert(b.date.clone(), b); }
        }
        if !has_more || earliest.as_str() <= warmup_start || cursor.as_deref().is_some_and(|p| earliest.as_str() >= p) { break; }
        cursor = Some(earliest);
    }
    Ok(by_date.into_values().collect())
}

pub async fn run_replay(mut cfg: ReplayConfig) -> Result<ReplayReport> {
    if cfg.horizon_days == 0 { bail!("--horizon-days must be >= 1"); }
    if cfg.symbols.is_empty() || cfg.dates.is_empty() { bail!("--symbols and --dates must both be non-empty"); }
    let mut trading_dates = BTreeSet::new();
    for raw_date in &cfg.dates {
        let d = NaiveDate::parse_from_str(raw_date.trim(), "%Y-%m-%d")
            .with_context(|| format!("invalid replay date `{raw_date}`"))?;
        if is_xnys_trading_day(d) {
            trading_dates.insert(d.format("%Y-%m-%d").to_string());
        }
    }
    cfg.dates = trading_dates.into_iter().collect();
    if cfg.dates.is_empty() {
        bail!("--dates must specify at least one XNYS trading day (YYYY-MM-DD)");
    }
    let cand_tpl = resolve_template_spec(&cfg.template_spec)?;
    let base_tpl = cfg.baseline_template_spec.as_deref().map(resolve_template_spec).transpose()?;
    let cand_policy = RiskPolicy::from_template_and_overrides_with_env(&cand_tpl.risk_profile, &RiskOverrides::default(), cfg.is_live)?;
    let base_policy = base_tpl.as_ref().map(|t| RiskPolicy::from_template_and_overrides_with_env(&t.risk_profile, &RiskOverrides::default(), cfg.is_live)).transpose()?;
    let any_regime_enabled = cand_policy.regime_policy.enabled || base_policy.as_ref().is_some_and(|p| p.regime_policy.enabled);
    let model = cfg.model.clone().or_else(|| env_opt(&cfg.env_vars, "OPENAI_MODEL")).unwrap_or_else(|| DEFAULT_OPENAI_MODEL.into());
    if let Some(reason) = check_replay_credentials(cfg.adapter, &cfg.env_vars) {
        return Ok(ReplayReport {
            status: ReplayStatus::NeedsKey, reason: Some(reason), adapter: cfg.adapter.as_str().into(),
            model: Some(model), dates: cfg.dates, symbols: cfg.symbols, horizon_days: cfg.horizon_days,
            platform_requests: 0, llm_requests: 0, baseline: None, candidate: None,
        });
    }
    let client = QuantVibeClient::new_with_policy(&cfg.api_base_url, cfg.api_key.clone(), UploadPolicy::Allowlist, &[])?
        .with_local_anonymous_reads(true);
    let adapter = build_adapter(&cfg)?;
    let (mut platform_requests, mut llm_requests) = (0usize, 0usize);
    let mut all_bars_by_sym: BTreeMap<String, Vec<CausalBar>> = BTreeMap::new();
    let mut symbol_meta_by_sym: BTreeMap<String, Option<(bool, Option<f64>)>> = BTreeMap::new();
    let mut instrument_inverse_flags: BTreeMap<String, bool> = BTreeMap::new();
    let min_date = cfg.dates.first().expect("non-empty dates");
    let max_date = cfg.dates.last().expect("non-empty dates");
    let warmup_start = (NaiveDate::parse_from_str(min_date, "%Y-%m-%d")? - ChronoDuration::days(120)).format("%Y-%m-%d").to_string();
    let scoring_cutoff = (NaiveDate::parse_from_str(max_date, "%Y-%m-%d")? + ChronoDuration::days((cfg.horizon_days * 3 + 14) as i64)).format("%Y-%m-%d").to_string();
    for sym in &cfg.symbols {
        let bars = fetch_ohlcv_range(&client, sym, &warmup_start, &scoring_cutoff, &mut platform_requests).await?;
        all_bars_by_sym.insert(sym.clone(), bars);
        let search_meta = match client.get_symbol_metadata(sym).await {
            Ok(val) => { platform_requests += 1; extract_symbol_metadata_from_search(&val, sym) }
            Err(QuantVibeClientError::HttpStatus { status: 404, .. }) => { platform_requests += 1; None }
            Err(e) if cfg.inverse_etfs.contains(sym) => { platform_requests += 1; let _ = e; None }
            Err(e) => { return Err(e).with_context(|| format!("symbol metadata lookup failed for {sym}")); }
        };
        let eff_meta = if cfg.inverse_etfs.contains(sym) {
            Some((true, search_meta.and_then(|(_, lev)| lev)))
        } else {
            search_meta
        };
        if let Some((is_inv, _)) = eff_meta {
            instrument_inverse_flags.insert(sym.clone(), is_inv);
        }
        symbol_meta_by_sym.insert(sym.clone(), eff_meta);
    }
    struct OwnedDay {
        date: String, gt_map: BTreeMap<String, GroundTruthPackProto>, gt_vec: Vec<GroundTruthPackProto>,
        quotes_map: BTreeMap<String, Value>, live_quotes: BTreeMap<String, LiveQuote>,
        spot_prices: BTreeMap<String, FixedDecimal>, market_cycle: Option<MarketCycleSnapshot>,
    }
    let mut owned_days = Vec::with_capacity(cfg.dates.len());
    for date in &cfg.dates {
        let (mut gt_map, mut gt_vec, mut quotes_map, mut live_quotes, mut spot_prices) = (BTreeMap::new(), Vec::new(), BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for sym in &cfg.symbols {
            let inv_meta = symbol_meta_by_sym.get(sym).copied().flatten();
            let causal_bars: Vec<CausalBar> = all_bars_by_sym
                .get(sym)
                .map(|v| v.iter().filter(|b| b.date.as_str() <= date.as_str()).cloned().collect())
                .unwrap_or_default();
            let (gt, qv, lq) = build_causal_ground_truth(sym, date, &causal_bars, inv_meta)?;
            if let Some(px) = lq.last_price { spot_prices.insert(sym.clone(), px); }
            gt_vec.push(gt.clone()); gt_map.insert(sym.clone(), gt); quotes_map.insert(sym.clone(), qv); live_quotes.insert(sym.clone(), lq);
        }
        let mc_val = client
            .get_market_cycle_as_of(Some(date))
            .await
            .with_context(|| format!("market-cycle request failed for {date}"))?;
        platform_requests += 1;
        let snap = MarketCycleSnapshot::from_json(&mc_val)
            .map_err(|e| anyhow::anyhow!("invalid market-cycle for {date}: {e}"))?;
        let raw_as_of = snap.as_of_date.as_deref().map(str::trim).filter(|s| !s.is_empty());
        let snap_ymd = raw_as_of
            .and_then(|s| s.get(..10))
            .filter(|d| NaiveDate::parse_from_str(d, "%Y-%m-%d").is_ok());
        if raw_as_of.is_some() && snap_ymd.is_none() {
            bail!("market-cycle returned malformed as_of_date {:?} for {date}", snap.as_of_date);
        }
        if snap_ymd.is_some_and(|d| d > date.as_str()) {
            bail!("market-cycle as_of_date {:?} exceeds replay date {date}", snap.as_of_date);
        }
        if any_regime_enabled && (!snap.available || snap_ymd.is_none()) {
            bail!(
                "market-cycle unavailable or missing as_of_date for {date} while regime_policy.enabled=true (available={}, as_of_date={:?})",
                snap.available, snap.as_of_date
            );
        }
        owned_days.push(OwnedDay { date: date.clone(), gt_map, gt_vec, quotes_map, live_quotes, spot_prices, market_cycle: Some(snap) });
    }
    let refs: Vec<DayInputs<'_>> = owned_days.iter().map(|d| DayInputs {
        date: &d.date, symbols: &cfg.symbols, gt_map: &d.gt_map, gt_vec: &d.gt_vec, quotes_map: &d.quotes_map,
        live_quotes: &d.live_quotes, spot_prices: &d.spot_prices, market_cycle: d.market_cycle.as_ref(),
        all_bars_by_sym: &all_bars_by_sym, instrument_inverse_flags: &instrument_inverse_flags,
    }).collect();
    let baseline = match base_tpl.as_ref() {
        Some(tpl) => Some(replay_template(cfg.baseline_template_spec.as_deref().unwrap_or(&tpl.slug), tpl, adapter.as_ref(), &cfg, &refs, &mut llm_requests).await?),
        None => None,
    };
    let candidate = Some(replay_template(&cfg.template_spec, &cand_tpl, adapter.as_ref(), &cfg, &refs, &mut llm_requests).await?);
    Ok(ReplayReport {
        status: ReplayStatus::Completed, reason: None, adapter: cfg.adapter.as_str().into(), model: Some(model),
        dates: cfg.dates, symbols: cfg.symbols, horizon_days: cfg.horizon_days, platform_requests, llm_requests, baseline, candidate,
    })
}

pub fn format_replay_markdown(r: &ReplayReport) -> String {
    let mut s = format!("## Causal Replay Summary (`{}` | status={:?})\nDates: `{}` | Symbols: `{}` | Horizon: {}d\nGross diagnostic only: daily bars do not establish executable spreads, net performance or excess return over SPY.\n",
        r.adapter, r.status, r.dates.join(","), r.symbols.join(","), r.horizon_days);
    if let Some(ref reason) = r.reason { s.push_str(&format!("Reason: {reason}\n")); }
    if r.baseline.is_some() || r.candidate.is_some() {
        s.push_str("\n| Role | Template | Prop/Acc/Rej | Fills/Miss | Win% | PnL$ | Ret% | MaxDD% | Ground% |\n|---|---|---|---|---|---|---|---|---|\n");
        for (role, opt) in [("baseline", &r.baseline), ("candidate", &r.candidate)] {
            if let Some(t) = opt {
                let win = t.causal_win_rate.map(|w| format!("{w:.1}%")).unwrap_or_else(|| "n/a".into());
                s.push_str(&format!("| {role} | {} ({}) | {}/{}/{} | {}/{} | {win} | {:.2} | {:.2}% | {:.2}% | {:.1}% |\n",
                    t.template_slug, t.template_version, t.proposed_orders, t.accepted_orders, t.rejected_orders,
                    t.filled_trades, t.limit_misses, t.total_pnl_usd, t.total_return_pct, t.max_drawdown_pct, t.grounding_pass_rate));
            }
        }
    }
    s
}

pub async fn handle_replay(args: ReplayArgs) -> Result<()> {
    let env_vars: Vec<(String, String)> = std::env::vars().collect();
    let api_base = args.api_base.clone().or_else(|| env_opt(&env_vars, "QUANTVIBE_API_BASE_URL"))
        .context("--api-base (or QUANTVIBE_API_BASE_URL) is required")?;
    let symbols: Vec<String> = args.symbols.split(',').map(canonicalize_symbol).filter(|s| !s.is_empty()).collect::<BTreeSet<_>>().into_iter().collect();
    let starting_cash = FixedDecimal::from_str_rounded(args.starting_cash.trim())
        .map_err(|e| anyhow::anyhow!("invalid --starting-cash `{}`: {e}", args.starting_cash))?;
    if !starting_cash.is_positive() { bail!("--starting-cash must be > 0"); }
    let inverse_etfs: BTreeSet<String> = args.inverse_etfs.as_deref().unwrap_or("")
        .split(',').map(canonicalize_symbol).filter(|s| !s.is_empty()).collect();
    let cfg = ReplayConfig {
        api_base_url: api_base, api_key: env_opt(&env_vars, "QUANTVIBE_API_KEY"), dates: parse_replay_dates(&args.dates)?,
        symbols, template_spec: args.template, baseline_template_spec: args.baseline_template,
        adapter: ReplayAdapterKind::parse(&args.adapter)?, openai_base_url: args.openai_base_url, model: args.model,
        horizon_days: args.horizon_days, starting_cash_usd: starting_cash, is_live: args.live, inverse_etfs, env_vars,
    };
    let report = run_replay(cfg).await?;
    let json_text = serde_json::to_string_pretty(&report)?;
    if let Some(ref out_path) = args.out {
        if let Some(parent) = out_path.parent().filter(|p| !p.as_os_str().is_empty()) { fs::create_dir_all(parent)?; }
        fs::write(out_path, format!("{json_text}\n"))?;
    }
    println!("{}", format_replay_markdown(&report));
    println!("{json_text}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::{Bytes, Incoming};
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    #[test]
    fn parse_replay_dates_skips_xnys_holidays_and_ny_close_converts_dst_and_early_closes() {
        // 2026-06-19 is Juneteenth (XNYS holiday); 2026-06-20/21 are weekend.
        let dates = parse_replay_dates("2026-06-18..2026-06-22").unwrap();
        assert_eq!(dates, vec!["2026-06-18", "2026-06-22"]);
        // Explicit holiday list drops holidays and fails when no trading day remains.
        assert_eq!(
            parse_replay_dates("2026-01-01,2026-01-02").unwrap(),
            vec!["2026-01-02"]
        );
        assert!(parse_replay_dates("2026-01-01").is_err());

        // EDT 16:00 ET = 20:00Z; EST 16:00 ET = 21:00Z; early closes = 13:00 ET.
        assert_eq!(
            ny_close_utc(NaiveDate::from_ymd_opt(2026, 6, 1).unwrap())
                .unwrap()
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            "2026-06-01T20:00:00Z"
        );
        assert_eq!(
            ny_close_utc(NaiveDate::from_ymd_opt(2026, 1, 5).unwrap())
                .unwrap()
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            "2026-01-05T21:00:00Z"
        );
        assert_eq!(
            ny_close_utc(NaiveDate::from_ymd_opt(2026, 12, 24).unwrap())
                .unwrap()
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            "2026-12-24T18:00:00Z"
        );
        assert_eq!(
            ny_close_utc(NaiveDate::from_ymd_opt(2025, 7, 3).unwrap())
                .unwrap()
                .to_rfc3339_opts(SecondsFormat::Secs, true),
            "2025-07-03T17:00:00Z"
        );

        let bar = CausalBar {
            date: "2026-01-05".into(),
            open: 99.0,
            high: 101.0,
            low: 98.5,
            close: 100.0,
            volume: Some(1_000.0),
        };
        let (gt, _, lq) = build_causal_ground_truth("SPY", "2026-01-05", &[bar], None).unwrap();
        assert_eq!(gt.as_of_utc, "2026-01-05T21:00:00Z");
        assert_eq!(lq.timestamp_utc.as_deref(), Some("2026-01-05T21:00:00Z"));
    }

    #[test]
    fn parse_bar_date_rejects_invalid_calendar_dates_and_response_has_more_checks_both_cases() {
        for bad in [
            json!({"sessionDate": {"year": 2026, "month": 2, "day": 30}}),
            json!({"sessionDate": {"year": 2026, "month": 13, "day": 1}}),
            json!({"sessionDate": {"year": 2026, "month": 1, "day": 0}}),
            json!({"sessionDate": {"year": -1, "month": 1, "day": 1}}),
            json!({"sessionDate": {"year": 10000, "month": 1, "day": 1}}),
            json!({"date": "2026-02-30"}),
        ] {
            assert_eq!(parse_bar_date(&bad), None, "expected None for {bad}");
        }
        assert_eq!(
            parse_bar_date(&json!({"sessionDate": {"year": 2026, "month": 6, "day": 1}})),
            Some("2026-06-01".to_string())
        );

        assert!(response_has_more(&json!({"hasMore": true})));
        assert!(response_has_more(&json!({"has_more": true})));
        assert!(response_has_more(&json!({"hasMore": null, "has_more": true})));
        assert!(!response_has_more(&json!({"hasMore": false})));
        assert!(!response_has_more(&json!({"has_more": false})));
        assert!(!response_has_more(&json!({})));
    }

    #[test]
    fn mixed_long_short_lots_keep_positive_avg_cost_and_margin_bp_does_not_inflate() {
        let mut spots = BTreeMap::new();
        spots.insert("SPY".to_string(), FixedDecimal::from_str_exact("120").unwrap());
        let open = vec![
            ReplayTradeLot {
                symbol: "SPY".into(),
                signed_qty: 100.0,
                entry_price: 100.0,
                reserved_price: 100.0,
                fill_date: "2026-06-01".into(),
                exit_date: "2026-06-05".into(),
                exit_price: 120.0,
                pnl_usd: 2000.0,
            },
            ReplayTradeLot {
                symbol: "SPY".into(),
                signed_qty: -50.0,
                entry_price: 220.0,
                reserved_price: 220.0,
                fill_date: "2026-06-02".into(),
                exit_date: "2026-06-04".into(),
                exit_price: 120.0,
                pnl_usd: 5000.0,
            },
        ];
        // Pending lot locks causal reserved_price=50 (NOT future entry_price=999!).
        let pending = vec![ReplayTradeLot {
            symbol: "QQQ".into(),
            signed_qty: 10.0,
            entry_price: 999.0,
            reserved_price: 50.0,
            fill_date: "2026-06-03".into(),
            exit_date: "2026-06-05".into(),
            exit_price: 1000.0,
            pnl_usd: 10.0,
        }];
        let cash = 101_000.0; // start 100k - 10k + 11k
        let nav = build_positions_and_nav(&open, &pending, cash, &spots).unwrap();
        assert_eq!(nav.positions.len(), 2);
        let long_pos = nav.positions.iter().find(|p| p.quantity.is_positive()).unwrap();
        let short_pos = nav.positions.iter().find(|p| p.quantity.is_negative()).unwrap();
        assert_eq!(long_pos.avg_cost.to_f64(), 100.0);
        assert_eq!(short_pos.avg_cost.to_f64(), 220.0);
        assert_eq!(long_pos.unrealized_pnl.to_f64(), 2000.0);
        assert_eq!(short_pos.unrealized_pnl.to_f64(), 5000.0);
        assert!((nav.unrealized_pnl - 7000.0).abs() < 1e-9);
        assert!((nav.equity_nav - 107_000.0).abs() < 1e-9);
        // gross_mv = 12k + 6k = 18k; pending_locked = 10 * 50 = 500 (not 9990).
        assert!((nav.gross_exposure - 18_500.0).abs() < 1e-9);
        assert!((nav.unencumbered_cash - (107_000.0 - 18_500.0)).abs() < 1e-9);

        // Exact-offsetting open lots still report combined unrealized PnL accurately.
        let equal_open = vec![
            open[0].clone(),
            ReplayTradeLot { signed_qty: -100.0, ..open[1].clone() },
        ];
        let eq_nav = build_positions_and_nav(&equal_open, &[], 112_000.0, &spots).unwrap();
        assert_eq!(eq_nav.positions.len(), 2);
        assert!((eq_nav.unrealized_pnl - 12_000.0).abs() < 1e-9);

        // Margin buying power when gross_exposure exceeds equity_nav must NOT inflate!
        assert_eq!(remaining_buying_power(true, 100_000.0, 150_000.0, 0.0), 50_000.0);
        assert_eq!(remaining_buying_power(true, 100_000.0, 220_000.0, 0.0), 0.0);
        assert_eq!(remaining_buying_power(false, 100_000.0, 60_000.0, 40_000.0), 40_000.0);
    }

    #[tokio::test]
    async fn run_replay_rejects_ungrounded_orders_paginates_has_more_and_skips_direct_holidays() {
        let seen_uris = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_uris_srv = Arc::clone(&seen_uris);
        let plat_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let plat_addr = plat_listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = plat_listener.accept().await else { break };
                let uris = Arc::clone(&seen_uris_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let uris = Arc::clone(&uris);
                        async move {
                            let pq = req.uri().path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default();
                            uris.lock().unwrap().push(pq.clone());
                            let body = if pq.starts_with("/api/v1/ohlcv/SPY") {
                                if pq.contains("before=2026-06-18") {
                                    json!({
                                        "has_more": false,
                                        "series": {"symbol": "SPY", "bars": [
                                            {"date": "2026-06-17", "open": 99.0, "high": 100.0, "low": 98.0, "close": 99.5, "volume": 1000.0}
                                        ]}
                                    })
                                } else {
                                    json!({
                                        "has_more": true,
                                        "series": {"symbol": "SPY", "bars": [
                                            {"date": "2026-06-18", "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0, "volume": 1000.0},
                                            {"date": "2026-06-22", "open": 100.0, "high": 115.0, "low": 99.0, "close": 112.0, "volume": 1000.0}
                                        ]}
                                    })
                                }
                            } else if pq.starts_with("/api/v1/symbols/search") {
                                json!({"query": "SPY", "count": 1, "results": [{"symbol": "SPY", "asset_class": "etf"}]})
                            } else if pq.starts_with("/api/v1/market-cycle") {
                                json!({
                                    "available": true,
                                    "as_of_date": "2026-06-18",
                                    "conclusion": {"phase": "BEAR_TREND", "bear_continuation_prob_pct": 20.0, "vix_ratio": 0.95}
                                })
                            } else {
                                json!({})
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("Content-Type", "application/json")
                                    .body(Full::new(Bytes::from(body.to_string())))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
                });
            }
        });

        let llm_hits = Arc::new(AtomicUsize::new(0));
        let llm_hits_srv = Arc::clone(&llm_hits);
        let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let llm_addr = llm_listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = llm_listener.accept().await else { break };
                let hits = Arc::clone(&llm_hits_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            let _ = req.into_body().collect().await;
                            let decision = json!({
                                "orders": [{
                                    "symbol": "SPY", "asset_type": "EQUITY", "side": "BUY",
                                    "order_type": "LIMIT", "order_class": "bracket", "quantity": 10.0,
                                    "limit_price": 100.5, "stop_loss_price": 95.0, "take_profit_price": 115.0,
                                    "time_in_force": "gtc", "rationale": "Hallucinated spot test"
                                }],
                                "order_adjustments": [],
                                "cited_metrics": {"SPY.spot_price": 180.0},
                                "run_analysis": {
                                    "summary": "test", "regime": "bear_trend", "market_outlook": "selective",
                                    "reviewed_investments": [], "key_metrics": [], "thinking_process": []
                                }
                            });
                            let resp = json!({
                                "id": "chatcmpl-dexter",
                                "object": "chat.completion",
                                "choices": [{"index": 0, "message": {"role": "assistant", "content": decision.to_string()}, "finish_reason": "stop"}]
                            });
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("Content-Type", "application/json")
                                    .body(Full::new(Bytes::from(resp.to_string())))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
                });
            }
        });

        let report = run_replay(ReplayConfig {
            api_base_url: format!("http://{plat_addr}"),
            api_key: None,
            dates: vec!["2026-06-18".into(), "2026-06-19".into()],
            symbols: vec!["SPY".into()],
            template_spec: "system-short-term-alpha".into(),
            baseline_template_spec: None,
            adapter: ReplayAdapterKind::OpenAiCompatible,
            openai_base_url: Some(format!("http://{llm_addr}/v1")),
            model: Some("gpt-4.1-mini".into()),
            horizon_days: 3,
            starting_cash_usd: FixedDecimal::from_str_exact("100000").unwrap(),
            is_live: false,
            inverse_etfs: BTreeSet::new(),
            env_vars: vec![("OPENAI_API_KEY".into(), "sk-canary-replay-dexter".into())],
        })
        .await
        .unwrap();

        assert_eq!(report.dates, vec!["2026-06-18"]);
        assert_eq!(llm_hits.load(Ordering::SeqCst), 1);
        let uris = seen_uris.lock().unwrap().clone();
        assert!(uris.iter().any(|u| u.starts_with("/api/v1/ohlcv/SPY") && u.contains("before=2026-06-18")));
        let cand = report.candidate.as_ref().unwrap();
        assert_eq!(cand.accepted_orders, 0);
        assert_eq!(cand.filled_trades, 0);
        assert_eq!(cand.rejections_by_code.get("DEXTER_GROUNDING_FAILED").copied(), Some(1));
        assert!(!cand.days[0].grounding_passed);
    }
}
