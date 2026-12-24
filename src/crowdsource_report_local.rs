//! Layer 1 strictly local-only personalized portfolio report builder.

use crate::broker::BrokerFill;
use crate::config::{AgentConfig, UploadPolicy};
use crate::crowdsource_report::cli::{persist_local_report, render_layer1_markdown};
use crate::crowdsource_report::{
    build_http_client, validate_api_base, validate_cadence, validate_report_date,
    CachedTickerReport,
};
use crate::dlp::redact_secrets;
use crate::quantvibe_client::assert_no_platform_forbidden_headers;
use crate::risk::AccountSnapshot;
use crate::state::{default_state_dir, resolve_runtime_state_path, RuntimeStateStore};
use crate::symbols::canonicalize_symbol;
use crate::ui_config::UiHistoryStore;
use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use prost::Message;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

const CONCENTRATION_WARN_PCT: f64 = 20.0;
const CONCENTRATION_CRIT_PCT: f64 = 35.0;
const DRAWDOWN_WARN_PCT: f64 = -15.0;
const LOW_CASH_WARN_PCT: f64 = 5.0;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LocalHolding {
    pub symbol: String,
    pub quantity: f64,
    pub avg_cost_usd: f64,
    pub mark_price_usd: f64,
    pub market_value_usd: f64,
    pub unrealized_pnl_usd: f64,
    #[serde(default)]
    pub asset_type: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct LocalFillSummary {
    #[prost(string, tag = "1")]
    pub client_fill_id: String,
    #[prost(string, tag = "2")]
    pub symbol: String,
    #[prost(string, tag = "3")]
    pub side: String,
    #[prost(double, tag = "4")]
    pub quantity: f64,
    #[prost(double, tag = "5")]
    pub fill_price_usd: f64,
    #[prost(double, tag = "6")]
    pub notional_usd: f64,
    #[prost(double, tag = "7")]
    pub realized_pnl_usd: f64,
    #[prost(string, tag = "8")]
    pub executed_at_utc: String,
    #[prost(string, tag = "9")]
    #[serde(default)]
    pub rationale: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LocalPortfolioSnapshot {
    pub equity_nav_usd: f64,
    pub cash_usd: f64,
    pub realized_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    #[serde(default)]
    pub holdings: Vec<LocalHolding>,
    #[serde(default)]
    pub watchlist: Vec<String>,
    #[serde(default)]
    pub recent_fills: Vec<LocalFillSummary>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
pub struct MacroReportSummary {
    #[prost(string, tag = "1")]
    #[serde(default)]
    pub id: String,
    #[prost(string, tag = "2")]
    #[serde(default)]
    pub title: String,
    #[prost(string, tag = "3")]
    #[serde(default)]
    pub regime: String,
    #[prost(string, tag = "4")]
    #[serde(default)]
    pub summary: String,
    #[prost(string, optional, tag = "5")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at_utc: Option<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct PortfolioSummaryMetrics {
    #[prost(double, tag = "1")]
    pub equity_nav_usd: f64,
    #[prost(double, tag = "2")]
    pub cash_usd: f64,
    #[prost(double, tag = "3")]
    pub invested_usd: f64,
    #[prost(double, tag = "4")]
    pub invested_pct: f64,
    #[prost(double, tag = "5")]
    pub cash_pct: f64,
    #[prost(double, tag = "6")]
    pub realized_pnl_usd: f64,
    #[prost(double, tag = "7")]
    pub unrealized_pnl_usd: f64,
    #[prost(uint64, tag = "8")]
    pub holdings_count: u64,
    #[prost(uint64, tag = "9")]
    pub watchlist_count: u64,
    #[prost(uint64, tag = "10")]
    pub recent_fills_count: u64,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct HoldingConsensusComparison {
    #[prost(string, tag = "1")]
    pub symbol: String,
    #[prost(double, tag = "2")]
    pub quantity: f64,
    #[prost(double, tag = "3")]
    pub avg_cost_usd: f64,
    #[prost(double, tag = "4")]
    pub mark_price_usd: f64,
    #[prost(double, tag = "5")]
    pub market_value_usd: f64,
    #[prost(double, tag = "6")]
    pub weight_pct: f64,
    #[prost(double, tag = "7")]
    pub unrealized_pnl_usd: f64,
    #[prost(double, tag = "8")]
    pub unrealized_pnl_pct: f64,
    #[prost(string, optional, tag = "9")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_stance: Option<String>,
    #[prost(double, optional, tag = "10")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_confidence: Option<f64>,
    #[prost(string, optional, tag = "11")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_headline_en: Option<String>,
    #[prost(string, repeated, tag = "12")]
    #[serde(default)]
    pub dissenting_notes: Vec<String>,
    #[prost(string, tag = "13")]
    pub alignment: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct WatchlistTickerSummary {
    #[prost(string, tag = "1")]
    pub symbol: String,
    #[prost(string, optional, tag = "2")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_stance: Option<String>,
    #[prost(double, optional, tag = "3")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_confidence: Option<f64>,
    #[prost(string, optional, tag = "4")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consensus_headline_en: Option<String>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct LocalFillReviewStats {
    #[prost(uint64, tag = "1")]
    pub buy_count: u64,
    #[prost(uint64, tag = "2")]
    pub sell_count: u64,
    #[prost(double, tag = "3")]
    pub total_notional_usd: f64,
    #[prost(double, tag = "4")]
    pub net_realized_pnl_usd: f64,
}

/// Strictly local-only personalized report matching `quantvibe.v1.LocalPortfolioReport`.
#[derive(Clone, PartialEq, Serialize, Deserialize, Message)]
pub struct LocalPortfolioReport {
    #[prost(uint32, tag = "1")]
    pub schema_version: u32,
    #[prost(string, tag = "2")]
    pub agent_id: String,
    #[prost(string, tag = "3")]
    pub cadence: String,
    #[prost(string, tag = "4")]
    pub report_date: String,
    #[prost(string, tag = "5")]
    pub generated_at_utc: String,
    #[prost(message, optional, tag = "6")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub macro_regime: Option<MacroReportSummary>,
    #[prost(message, optional, tag = "7")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub portfolio_summary: Option<PortfolioSummaryMetrics>,
    #[prost(message, repeated, tag = "8")]
    #[serde(default)]
    pub holding_assessments: Vec<HoldingConsensusComparison>,
    #[prost(message, repeated, tag = "9")]
    #[serde(default)]
    pub watchlist_assessments: Vec<WatchlistTickerSummary>,
    #[prost(message, optional, tag = "10")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recent_fill_stats: Option<LocalFillReviewStats>,
    #[prost(message, repeated, tag = "11")]
    #[serde(default)]
    pub recent_fill_review: Vec<LocalFillSummary>,
    #[prost(string, repeated, tag = "12")]
    #[serde(default)]
    pub risk_alerts: Vec<String>,
}

pub type PersonalizedPortfolioReport = LocalPortfolioReport;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedLocalReportPaths {
    pub binpb_path: PathBuf,
    pub json_path: PathBuf,
    pub yaml_path: PathBuf,
    pub markdown_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Layer1ReportResult {
    pub report: LocalPortfolioReport,
    pub markdown: String,
    pub paths: SavedLocalReportPaths,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LocalReportEntry {
    pub cadence: String,
    pub report_date: String,
    pub generated_at_utc: String,
    pub relative_json_path: String,
    pub has_binpb: bool,
    pub has_yaml: bool,
    pub has_markdown: bool,
    pub report: LocalPortfolioReport,
}

/// Inputs for [`run_personalized_portfolio_layer1`]. Private fields never leave disk.
#[derive(Debug, Clone)]
pub struct Layer1ReportInput {
    pub agent_id: String,
    pub cadence: String,
    pub report_date: String,
    pub state_dir: PathBuf,
    pub api_base_url: Option<String>,
    pub api_key: Option<String>,
    pub upload_policy: UploadPolicy,
    pub allowed_upload_hosts: Vec<String>,
    pub portfolio: LocalPortfolioSnapshot,
    pub ticker_reports: BTreeMap<String, CachedTickerReport>,
}

/// Resolves the root local state directory whose `reports/{cadence}/` subtree holds Layer 1 files.
pub fn resolve_reports_state_dir(cfg: &AgentConfig) -> PathBuf {
    let runtime = resolve_runtime_state_path(cfg);
    runtime
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(default_state_dir)
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Merges optional live broker snapshot/fills with persisted local state and UI history.
pub fn load_local_portfolio_snapshot(
    cfg: &AgentConfig,
    broker_account: Option<&AccountSnapshot>,
    broker_fills: &[BrokerFill],
) -> LocalPortfolioSnapshot {
    let (runtime_state, _) = RuntimeStateStore::from_config(cfg).load_or_quarantine();
    let history = UiHistoryStore::from_config(cfg).load();

    let (equity_nav_usd, cash_usd, realized_pnl_usd, unrealized_pnl_usd, holdings) =
        if let Some(acct) = broker_account {
            let holdings = acct
                .positions
                .iter()
                .map(|p| LocalHolding {
                    symbol: canonicalize_symbol(&p.symbol),
                    quantity: p.quantity.to_f64(),
                    avg_cost_usd: p.avg_cost.to_f64(),
                    mark_price_usd: p.mark_price.to_f64(),
                    market_value_usd: p.market_value.to_f64(),
                    unrealized_pnl_usd: p.unrealized_pnl.to_f64(),
                    asset_type: format!("{:?}", p.asset_type).to_ascii_lowercase(),
                })
                .collect();
            (
                acct.equity_nav.to_f64(),
                acct.cash.to_f64(),
                acct.realized_pnl.to_f64(),
                acct.unrealized_pnl.to_f64(),
                holdings,
            )
        } else if let Some(last) = history.recent_runs.first() {
            (
                last.equity_nav,
                last.cash,
                last.realized_pnl,
                last.unrealized_pnl,
                Vec::new(),
            )
        } else {
            let realized = runtime_state.cumulative_realized_pnl().to_f64();
            (0.0, 0.0, realized, 0.0, Vec::new())
        };

    let mut watchlist_set = BTreeSet::new();
    for sym in &cfg.symbols {
        let c = canonicalize_symbol(sym);
        if !c.is_empty() {
            watchlist_set.insert(c);
        }
    }
    if let Some(cached) = &runtime_state.cached_watchlist_pool {
        for sym in &cached.symbols {
            let c = canonicalize_symbol(sym);
            if !c.is_empty() {
                watchlist_set.insert(c);
            }
        }
    }

    let recent_fills = if !broker_fills.is_empty() {
        broker_fills
            .iter()
            .take(50)
            .map(|f| LocalFillSummary {
                client_fill_id: f.client_fill_id.clone(),
                symbol: canonicalize_symbol(&f.symbol),
                side: format!("{:?}", f.side).to_ascii_uppercase(),
                quantity: f.quantity.to_f64(),
                fill_price_usd: f.fill_price.to_f64(),
                notional_usd: f.notional.to_f64(),
                realized_pnl_usd: f.realized_pnl.to_f64(),
                executed_at_utc: f.executed_at_utc.clone(),
                rationale: f.rationale.clone(),
            })
            .collect()
    } else {
        history
            .recent_fills
            .into_iter()
            .take(50)
            .map(|f| LocalFillSummary {
                client_fill_id: f.client_fill_id,
                symbol: canonicalize_symbol(&f.symbol),
                side: f.side.to_ascii_uppercase(),
                quantity: f.quantity,
                fill_price_usd: f.fill_price,
                notional_usd: f.notional,
                realized_pnl_usd: f.realized_pnl,
                executed_at_utc: f.executed_at_utc,
                rationale: f.rationale,
            })
            .collect()
    };

    LocalPortfolioSnapshot {
        equity_nav_usd,
        cash_usd,
        realized_pnl_usd,
        unrealized_pnl_usd,
        holdings,
        watchlist: watchlist_set.into_iter().collect(),
        recent_fills,
    }
}

/// Strictly read-only fetch of the latest system macro report (`GET /api/v1/reports/{cadence}?limit=1`).
/// Sends zero portfolio data.
pub async fn fetch_system_macro_report(
    api_base_url: &str,
    api_key: &str,
    upload_policy: UploadPolicy,
    allowed_upload_hosts: &[String],
    cadence: &str,
) -> Result<Option<MacroReportSummary>> {
    let base = validate_api_base(api_base_url, upload_policy, allowed_upload_hosts)?;
    let cad = validate_cadence(cadence)?;
    let token = api_key.trim();
    if token.is_empty() {
        return Ok(None);
    }
    let url = format!("{base}/api/v1/reports/{cad}?limit=1");
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
        .context("invalid Authorization header")?;
    auth.set_sensitive(true);
    headers.insert(AUTHORIZATION, auth);
    assert_no_platform_forbidden_headers(&headers)?;

    let http = build_http_client(Duration::from_secs(20))?;
    let resp = http
        .get(&url)
        .headers(headers)
        .send()
        .await
        .map_err(|e| anyhow!("macro report fetch failed: {}", e.without_url()))?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let status = resp.status();
    let body = crate::quantvibe_client::read_response_text_bounded(
        resp,
        crate::quantvibe_client::MAX_HTTP_RESPONSE_BYTES,
    )
    .await
    .map_err(|e| anyhow!("macro report body read failed: {e}"))?;
    if !status.is_success() {
        bail!(
            "macro report endpoint returned HTTP {}: {}",
            status.as_u16(),
            redact_secrets(&body, &[token])
        );
    }
    let val: Value = serde_json::from_str(&body).context("invalid macro report JSON")?;
    let item = val
        .get("reports")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
        .or_else(|| val.get("items").and_then(Value::as_array).and_then(|a| a.first()))
        .or_else(|| val.get("report"))
        .or_else(|| val.as_object().map(|_| &val));
    let Some(obj) = item.and_then(Value::as_object) else {
        return Ok(None);
    };
    let str_field = |keys: &[&str]| -> String {
        keys.iter()
            .find_map(|k| obj.get(*k).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_owned()
    };
    let summary = MacroReportSummary {
        id: str_field(&["id", "report_id"]),
        title: str_field(&["title", "headline_en", "headline"]),
        regime: str_field(&["regime", "market_regime", "cycle_phase"]),
        summary: str_field(&["summary", "summary_en", "executive_summary"]),
        published_at_utc: obj
            .get("published_at_utc")
            .or_else(|| obj.get("created_at_utc"))
            .and_then(Value::as_str)
            .map(str::to_owned),
    };
    if summary.title.is_empty() && summary.regime.is_empty() && summary.summary.is_empty() {
        return Ok(None);
    }
    Ok(Some(summary))
}

/// Builds and saves a private Layer 1 personalized portfolio report under
/// `{state_dir}/reports/{cadence}/{report_date}.{json,md}` (no symlinks, mode `0600`).
/// Never uploads private holdings, fills, equity, or report artifacts.
pub async fn run_personalized_portfolio_layer1(
    input: &Layer1ReportInput,
) -> Result<Layer1ReportResult> {
    let cad = validate_cadence(&input.cadence)?;
    validate_report_date(&input.report_date)?;
    let date_str = input.report_date.trim();

    let macro_regime = match (input.api_base_url.as_deref(), input.api_key.as_deref()) {
        (Some(base), Some(key)) if !base.trim().is_empty() && !key.trim().is_empty() => {
            fetch_system_macro_report(
                base,
                key,
                input.upload_policy,
                &input.allowed_upload_hosts,
                cad,
            )
            .await?
        }
        _ => None,
    };

    let p = &input.portfolio;
    let invested_usd: f64 = p
        .holdings
        .iter()
        .map(|h| h.market_value_usd.abs())
        .filter(|v| v.is_finite())
        .sum();
    let cash_non_neg = if p.cash_usd.is_finite() {
        p.cash_usd.max(0.0)
    } else {
        0.0
    };
    let nav = if p.equity_nav_usd.is_finite() && p.equity_nav_usd > 0.0 {
        p.equity_nav_usd
    } else {
        (invested_usd + cash_non_neg).max(0.0)
    };
    let invested_pct = pct_of(invested_usd, nav);
    let cash_pct = pct_of(p.cash_usd, nav);

    let mut held_symbols = BTreeSet::new();
    let mut holding_assessments = Vec::with_capacity(p.holdings.len());
    let mut risk_alerts = Vec::new();

    for h in &p.holdings {
        let sym = canonicalize_symbol(&h.symbol);
        held_symbols.insert(sym.clone());
        let weight_pct = pct_of(h.market_value_usd.abs(), nav);
        let is_option = h.asset_type.trim().eq_ignore_ascii_case("option")
            || crate::broker::alpaca::parse_occ_option_symbol_full(&sym).is_some();
        let multiplier = if is_option { 100.0 } else { 1.0 };
        let cost_basis = h.avg_cost_usd.abs() * h.quantity.abs() * multiplier;
        let unrealized_pnl_pct = pct_of(h.unrealized_pnl_usd, cost_basis);
        let l2 = input.ticker_reports.get(&sym);
        let stance = l2.map(|r| r.stance.to_ascii_lowercase());
        let alignment = classify_holding_alignment(h.quantity, stance.as_deref());

        if weight_pct >= CONCENTRATION_CRIT_PCT {
            risk_alerts.push(format!(
                "CRITICAL concentration: {sym} is {weight_pct:.1}% of equity NAV (>= {CONCENTRATION_CRIT_PCT:.0}%)"
            ));
        } else if weight_pct >= CONCENTRATION_WARN_PCT {
            risk_alerts.push(format!(
                "Concentration alert: {sym} is {weight_pct:.1}% of equity NAV (>= {CONCENTRATION_WARN_PCT:.0}%)"
            ));
        }
        if alignment == "conflict_bearish_on_long" || alignment == "conflict_bullish_on_short" {
            risk_alerts.push(format!(
                "Consensus conflict on {sym}: position alignment is {alignment}"
            ));
        }
        if cost_basis > 0.0 && unrealized_pnl_pct <= DRAWDOWN_WARN_PCT {
            risk_alerts.push(format!(
                "Unrealized drawdown alert: {sym} is {unrealized_pnl_pct:.1}% vs cost basis"
            ));
        }
        if l2.is_none() {
            risk_alerts.push(format!("No Layer 2 ticker consensus report available for {sym}"));
        }

        holding_assessments.push(HoldingConsensusComparison {
            symbol: sym,
            quantity: h.quantity,
            avg_cost_usd: h.avg_cost_usd,
            mark_price_usd: h.mark_price_usd,
            market_value_usd: h.market_value_usd,
            weight_pct: round2(weight_pct),
            unrealized_pnl_usd: h.unrealized_pnl_usd,
            unrealized_pnl_pct: round2(unrealized_pnl_pct),
            consensus_stance: l2.map(|r| r.stance.clone()),
            consensus_confidence: l2.map(|r| r.confidence),
            consensus_headline_en: l2.map(|r| r.headline_en.clone()),
            dissenting_notes: l2.map(|r| r.dissenting_notes.clone()).unwrap_or_default(),
            alignment,
        });
    }

    if nav > 0.0 && cash_pct < LOW_CASH_WARN_PCT {
        risk_alerts.push(format!(
            "Low cash buffer: {cash_pct:.1}% of equity NAV (< {LOW_CASH_WARN_PCT:.0}%)"
        ));
    }
    if let Some(m) = &macro_regime {
        let reg_lower = m.regime.to_ascii_lowercase();
        if invested_pct > 70.0
            && (reg_lower.contains("bear")
                || reg_lower.contains("risk_off")
                || reg_lower.contains("risk-off")
                || reg_lower.contains("contraction")
                || reg_lower.contains("stress"))
        {
            risk_alerts.push(format!(
                "Macro regime `{}` with elevated gross exposure ({invested_pct:.1}%)",
                m.regime
            ));
        }
    }

    let watchlist_assessments: Vec<WatchlistTickerSummary> = p
        .watchlist
        .iter()
        .map(|s| canonicalize_symbol(s))
        .filter(|s| !s.is_empty() && !held_symbols.contains(s))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|sym| {
            let l2 = input.ticker_reports.get(&sym);
            WatchlistTickerSummary {
                symbol: sym,
                consensus_stance: l2.map(|r| r.stance.clone()),
                consensus_confidence: l2.map(|r| r.confidence),
                consensus_headline_en: l2.map(|r| r.headline_en.clone()),
            }
        })
        .collect();

    let mut fill_stats = LocalFillReviewStats::default();
    for f in &p.recent_fills {
        if f.side.to_ascii_uppercase().starts_with("BUY") {
            fill_stats.buy_count += 1;
        } else {
            fill_stats.sell_count += 1;
        }
        if f.notional_usd.is_finite() {
            fill_stats.total_notional_usd += f.notional_usd.abs();
        }
        if f.realized_pnl_usd.is_finite() {
            fill_stats.net_realized_pnl_usd += f.realized_pnl_usd;
        }
    }
    fill_stats.total_notional_usd = round2(fill_stats.total_notional_usd);
    fill_stats.net_realized_pnl_usd = round2(fill_stats.net_realized_pnl_usd);

    let report = LocalPortfolioReport {
        schema_version: 1,
        agent_id: input.agent_id.clone(),
        cadence: cad.to_owned(),
        report_date: date_str.to_owned(),
        generated_at_utc: Utc::now().to_rfc3339(),
        macro_regime,
        portfolio_summary: Some(PortfolioSummaryMetrics {
            equity_nav_usd: round2(p.equity_nav_usd),
            cash_usd: round2(p.cash_usd),
            invested_usd: round2(invested_usd),
            invested_pct: round2(invested_pct),
            cash_pct: round2(cash_pct),
            realized_pnl_usd: round2(p.realized_pnl_usd),
            unrealized_pnl_usd: round2(p.unrealized_pnl_usd),
            holdings_count: holding_assessments.len() as u64,
            watchlist_count: watchlist_assessments.len() as u64,
            recent_fills_count: p.recent_fills.len() as u64,
        }),
        holding_assessments,
        watchlist_assessments,
        recent_fill_stats: Some(fill_stats),
        recent_fill_review: p.recent_fills.clone(),
        risk_alerts,
    };

    let markdown = render_layer1_markdown(&report);
    let paths = persist_local_report(&input.state_dir, cad, date_str, &report, &markdown)?;
    Ok(Layer1ReportResult {
        report,
        markdown,
        paths,
    })
}

fn classify_holding_alignment(quantity: f64, stance: Option<&str>) -> String {
    let Some(st) = stance else {
        return "no_ticker_report".to_owned();
    };
    if quantity > 0.0 {
        match st {
            "bullish" => "aligned_long",
            "bearish" => "conflict_bearish_on_long",
            _ => "neutral_hold",
        }
    } else if quantity < 0.0 {
        match st {
            "bearish" => "aligned_short",
            "bullish" => "conflict_bullish_on_short",
            _ => "neutral_hold",
        }
    } else {
        "flat"
    }
    .to_owned()
}

fn pct_of(part: f64, whole: f64) -> f64 {
    if part.is_finite() && whole.is_finite() && whole > 0.0 {
        (part / whole) * 100.0
    } else {
        0.0
    }
}

fn round2(v: f64) -> f64 {
    if v.is_finite() {
        (v * 100.0).round() / 100.0
    } else {
        0.0
    }
}
