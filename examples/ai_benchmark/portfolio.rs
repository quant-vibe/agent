//! Deterministic portfolio ledger, causal gap-open & intraday bracket mechanics,
//! free-cash / collateral accounting, point-in-time evaluation context builders, and indicators.

use crate::dataset::{DatasetPack, SessionSnapshot};
use crate::fs_safe::{read_regular_text, MAX_DATASET_FILE_BYTES};
use crate::mandate_scope::scope_ground_truth_pack;
use anyhow::{bail, ensure, Context, Result};
use chrono::NaiveDate;
use quant_agent::adapters::{CycleContext, MarketSessionContext};
use quant_agent::broker::{AssetSpec, LiveQuote};
use quant_agent::config::RiskOverrides;
use quant_agent::decimal::FixedDecimal;
use quant_agent::mandate::Mandate;
use quant_agent::permission::{MarketSession, ScheduleMode};
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderIntent, OrderSide, PositionSnapshot, RiskPolicy,
};
use quant_agent::symbols::canonicalize_symbol;
use quant_agent::templates::ParsedTemplate;
use quant_agent::wire::GroundTruthPackProto;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;

pub const EPSILON: f64 = 1e-12;
pub const MAX_STARTING_CASH_USD: f64 = 1_000_000_000.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderRejectionRecord {
    pub symbol: String,
    pub side: String,
    pub code: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CausalFillRecord {
    pub fill_session: String,
    pub symbol: String,
    pub side: String,
    pub quantity: f64,
    pub fill_price: f64,
    pub notional_usd: f64,
    pub friction_1x_usd: f64,
    pub trigger: String,
}

#[derive(Debug, Clone)]
pub struct HeldPosition {
    pub quantity: f64,
    pub avg_cost: f64,
    pub stop_loss_price: Option<f64>,
    pub take_profit_price: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct PortfolioLedger {
    pub cash_usd: f64,
    pub peak_equity_usd: f64,
    pub prev_close_equity_usd: f64,
    pub starting_cash_usd: f64,
    pub realized_pnl_usd: f64,
    pub positions: BTreeMap<String, HeldPosition>,
}

impl PortfolioLedger {
    pub fn new(starting_cash_usd: f64) -> Result<Self> {
        ensure!(
            starting_cash_usd.is_finite()
                && (1_000.0..=MAX_STARTING_CASH_USD).contains(&starting_cash_usd),
            "starting_cash_usd must be finite and within [1000.0, {MAX_STARTING_CASH_USD}]"
        );
        Ok(Self {
            cash_usd: starting_cash_usd,
            peak_equity_usd: starting_cash_usd,
            prev_close_equity_usd: starting_cash_usd,
            starting_cash_usd,
            realized_pnl_usd: 0.0,
            positions: BTreeMap::new(),
        })
    }

    pub fn mark_equity(&self, dataset: &DatasetPack, session: NaiveDate) -> Result<f64> {
        let mut eq = self.cash_usd;
        for (sym, pos) in &self.positions {
            let bar = dataset
                .bar_on(sym, session)
                .with_context(|| format!("missing mark bar for `{sym}` on `{session}`"))?;
            eq += pos.quantity * bar.close;
        }
        Ok(eq)
    }

    pub fn mark_equity_and_gross_at_open(
        &self,
        dataset: &DatasetPack,
        session: NaiveDate,
    ) -> Result<(f64, f64)> {
        let mut eq = self.cash_usd;
        let mut gross = 0.0;
        for (sym, pos) in &self.positions {
            let bar = dataset
                .bar_on(sym, session)
                .with_context(|| format!("missing open bar for `{sym}` on `{session}`"))?;
            eq += pos.quantity * bar.open;
            gross += pos.quantity.abs() * bar.open;
        }
        Ok((eq, gross))
    }

    pub fn to_account_snapshot(
        &self,
        dataset: &DatasetPack,
        session: NaiveDate,
        as_of_utc: &str,
        allow_short: bool,
        allow_margin: bool,
    ) -> Result<AccountSnapshot> {
        let mut pos_snaps = Vec::with_capacity(self.positions.len());
        let mut unrealized = 0.0;
        let mut positions_mv = 0.0;
        let mut gross_exposure = 0.0;
        for (sym, pos) in &self.positions {
            let bar = dataset
                .bar_on(sym, session)
                .with_context(|| format!("missing mark bar for `{sym}` on `{session}`"))?;
            let mv = pos.quantity * bar.close;
            let upnl = pos.quantity * (bar.close - pos.avg_cost);
            positions_mv += mv;
            gross_exposure += mv.abs();
            unrealized += upnl;
            pos_snaps.push(PositionSnapshot {
                symbol: sym.clone(),
                asset_type: AssetType::Equity,
                quantity: fixed_from_f64_or_zero(pos.quantity),
                avg_cost: fixed_from_f64_or_zero(pos.avg_cost),
                mark_price: fixed_from_f64_or_zero(bar.close),
                market_value: fixed_from_f64_or_zero(mv),
                unrealized_pnl: fixed_from_f64_or_zero(upnl),
                option_type: None,
                strike: None,
                expiration: None,
            });
        }
        let equity = self.cash_usd + positions_mv;
        // Free unencumbered cash excludes restricted short-sale proceeds (matches src/replay.rs).
        let free_cash = (equity - gross_exposure).max(0.0);
        let buying_power = if allow_margin {
            (equity * 2.0 - gross_exposure).max(0.0)
        } else {
            free_cash
        };
        let roi_pct = ((equity - self.starting_cash_usd) / self.starting_cash_usd) * 100.0;
        let dd_pct = if self.peak_equity_usd > 0.0 && equity < self.peak_equity_usd {
            ((self.peak_equity_usd - equity) / self.peak_equity_usd) * 100.0
        } else {
            0.0
        };
        let free_cash_fixed = fixed_from_f64_or_zero(free_cash);
        let bp_fixed = fixed_from_f64_or_zero(buying_power);
        let eq_fixed = fixed_from_f64_or_zero(equity.max(0.0));
        let last_eq_fixed = fixed_from_f64_or_zero(self.prev_close_equity_usd.max(0.0));
        Ok(AccountSnapshot {
            as_of_utc: as_of_utc.to_owned(),
            equity_nav: eq_fixed,
            cash: free_cash_fixed,
            buying_power: bp_fixed,
            realized_pnl: fixed_from_f64_or_zero(self.realized_pnl_usd),
            unrealized_pnl: fixed_from_f64_or_zero(unrealized),
            roi_pct: fixed_from_f64_or_zero(roi_pct),
            drawdown_pct: fixed_from_f64_or_zero(dd_pct),
            positions: pos_snaps,
            last_equity: last_eq_fixed,
            non_marginable_buying_power: Some(free_cash_fixed),
            shorting_enabled: allow_short,
            ..AccountSnapshot::default()
        })
    }

    pub fn apply_trade(
        &mut self,
        symbol: &str,
        side: OrderSide,
        qty: f64,
        price: f64,
        stop_loss: Option<f64>,
        take_profit: Option<f64>,
    ) {
        let signed_delta = match side {
            OrderSide::Buy => qty,
            OrderSide::Sell => -qty,
        };
        self.cash_usd -= signed_delta * price;

        match self.positions.get_mut(symbol) {
            None => {
                self.positions.insert(
                    symbol.to_owned(),
                    HeldPosition {
                        quantity: signed_delta,
                        avg_cost: price,
                        stop_loss_price: stop_loss,
                        take_profit_price: take_profit,
                    },
                );
            }
            Some(pos) => {
                let prev_qty = pos.quantity;
                let new_qty = prev_qty + signed_delta;
                if prev_qty.signum() == signed_delta.signum() {
                    let total_abs = prev_qty.abs() + signed_delta.abs();
                    pos.avg_cost =
                        (prev_qty.abs() * pos.avg_cost + signed_delta.abs() * price) / total_abs;
                    pos.quantity = new_qty;
                    if stop_loss.is_some() {
                        pos.stop_loss_price = stop_loss;
                    }
                    if take_profit.is_some() {
                        pos.take_profit_price = take_profit;
                    }
                } else {
                    let closed_qty = prev_qty.abs().min(signed_delta.abs());
                    let pnl_per_share = if prev_qty > 0.0 {
                        price - pos.avg_cost
                    } else {
                        pos.avg_cost - price
                    };
                    self.realized_pnl_usd += closed_qty * pnl_per_share;
                    if new_qty.abs() <= EPSILON {
                        self.positions.remove(symbol);
                    } else if new_qty.signum() != prev_qty.signum() {
                        pos.quantity = new_qty;
                        pos.avg_cost = price;
                        pos.stop_loss_price = stop_loss;
                        pos.take_profit_price = take_profit;
                    } else {
                        pos.quantity = new_qty;
                    }
                }
            }
        }
    }

    pub fn is_risk_reducing(&self, order: &OrderIntent) -> bool {
        let canon = canonicalize_symbol(&order.symbol);
        let Some(pos) = self.positions.get(&canon) else {
            return false;
        };
        let qty = order.quantity.to_f64();
        match order.side {
            OrderSide::Sell => pos.quantity > 0.0 && qty <= pos.quantity + EPSILON,
            OrderSide::Buy => pos.quantity < 0.0 && qty <= pos.quantity.abs() + EPSILON,
        }
    }
}

pub fn fixed_from_f64_or_zero(v: f64) -> FixedDecimal {
    if !v.is_finite() {
        return FixedDecimal::ZERO;
    }
    let rounded = (v * 1_000_000.0).round() / 1_000_000.0;
    FixedDecimal::from_f64_checked(rounded).unwrap_or(FixedDecimal::ZERO)
}

/// Phase 1 (Opening Auction): Evaluates carried GTC bracket stop-loss / take-profit gaps at
/// `open` BEFORE any new opening or trim orders execute. Stop-loss is checked before take-profit.
pub fn check_opening_gap_bracket_exit(
    pos: &HeldPosition,
    open: f64,
) -> Option<(f64, &'static str)> {
    if pos.quantity > 0.0 {
        if pos.stop_loss_price.is_some_and(|sl| open <= sl) {
            return Some((open, "bracket_stop_loss_gap_open"));
        }
        if pos.take_profit_price.is_some_and(|tp| open >= tp) {
            return Some((open, "bracket_take_profit_gap_open"));
        }
    } else if pos.quantity < 0.0 {
        if pos.stop_loss_price.is_some_and(|sl| open >= sl) {
            return Some((open, "bracket_stop_loss_gap_open"));
        }
        if pos.take_profit_price.is_some_and(|tp| open <= tp) {
            return Some((open, "bracket_take_profit_gap_open"));
        }
    }
    None
}

/// Phase 3 (Intraday): Evaluates resting bracket exits strictly within `[low, high]`,
/// prioritizing stop-loss conservatively over take-profit whenever both touch in the same bar
/// and clamping any gap-breached price to `open` (never filling outside `[low, high]`).
pub fn check_intraday_bracket_exit(
    pos: &HeldPosition,
    open: f64,
    high: f64,
    low: f64,
) -> Option<(f64, &'static str)> {
    if pos.quantity > 0.0 {
        if let Some(sl) = pos.stop_loss_price {
            if open <= sl {
                return Some((open, "bracket_stop_loss_gap_open"));
            }
            if low <= sl {
                return Some((sl.clamp(low, high), "bracket_stop_loss"));
            }
        }
        if let Some(tp) = pos.take_profit_price {
            if open >= tp {
                return Some((open, "bracket_take_profit_gap_open"));
            }
            if high >= tp {
                return Some((tp.clamp(low, high), "bracket_take_profit"));
            }
        }
    } else if pos.quantity < 0.0 {
        if let Some(sl) = pos.stop_loss_price {
            if open >= sl {
                return Some((open, "bracket_stop_loss_gap_open"));
            }
            if high >= sl {
                return Some((sl.clamp(low, high), "bracket_stop_loss"));
            }
        }
        if let Some(tp) = pos.take_profit_price {
            if open <= tp {
                return Some((open, "bracket_take_profit_gap_open"));
            }
            if low <= tp {
                return Some((tp.clamp(low, high), "bracket_take_profit"));
            }
        }
    }
    None
}

pub fn build_benchmark_risk_policy(template: &ParsedTemplate) -> Result<RiskPolicy> {
    RiskPolicy::from_template_and_overrides_with_env(
        &template.risk_profile,
        &RiskOverrides::default(),
        true,
    )
    .map_err(|e| anyhow::anyhow!("failed constructing RiskPolicy from template: {e}"))
}

#[allow(clippy::too_many_arguments)]
pub fn build_prompt_cycle_context(
    dataset: &DatasetPack,
    template: &ParsedTemplate,
    risk_policy: &RiskPolicy,
    account: &AccountSnapshot,
    agent_id: &str,
    decision_session: NaiveDate,
    trial_index: usize,
) -> CycleContext {
    CycleContext {
        run_id: format!(
            "controlled-{}-{}-t{}",
            dataset.manifest.dataset_id, decision_session, trial_index
        ),
        agent_id: agent_id.to_owned(),
        template: template.clone(),
        account: account.clone(),
        open_orders: Vec::new(),
        // Deliberately empty so the AI MUST invoke our Controlled Historical MCP tools to retrieve
        // any quotes, ground-truth packs, or desk/tactical cards.
        quotes: BTreeMap::new(),
        ground_truth: BTreeMap::new(),
        desk_cards: BTreeMap::new(),
        symbols: dataset.manifest.universe.clone(),
        benchmark_symbol: dataset.manifest.benchmark_symbol.clone(),
        risk_policy: risk_policy.clone(),
        market_session: Some(MarketSessionContext {
            session_phase: "regular".to_owned(),
            session: MarketSession::Regular,
            can_trade_equities: true,
            can_trade_options: false,
            is_extended_hours: false,
            schedule_mode: ScheduleMode::Hours23_5.as_str().to_owned(),
            overnight_tradable_by_symbol: BTreeMap::new(),
        }),
        permission_summary: None,
        permission_feedback: Vec::new(),
        unprotected_holdings: Vec::new(),
        wash_sale_cooldowns: Vec::new(),
        same_session_closed: Vec::new(),
        watched_symbols: Vec::new(),
        strategy_pool_items: Vec::new(),
        option_chains: BTreeMap::new(),
        market_cycle: None,
        news_review: Vec::new(),
        price_review: None,
        effective_regime_guidance: None,
    }
}

#[allow(clippy::type_complexity)]
pub fn build_point_in_time_eval_maps(
    dataset: &DatasetPack,
    mandate: Mandate,
    risk_policy: &RiskPolicy,
    decision_session: NaiveDate,
    snap: &SessionSnapshot,
) -> (
    BTreeMap<String, LiveQuote>,
    BTreeMap<String, FixedDecimal>,
    BTreeMap<String, AssetSpec>,
    BTreeMap<String, GroundTruthPackProto>,
    BTreeMap<String, Value>,
) {
    let mut live_quotes = BTreeMap::new();
    let mut spot_prices = BTreeMap::new();
    let mut asset_specs = BTreeMap::new();
    let mut gt_packs = BTreeMap::new();
    let mut desk_cards = BTreeMap::new();

    let half_spread_frac = dataset.manifest.cost_schedule.half_spread_bps / 10_000.0;
    let at_or_after_close =
        crate::dataset::snapshot_is_at_or_after_close(snap, decision_session).unwrap_or(false);
    for sym in &dataset.manifest.universe {
        asset_specs.insert(
            sym.clone(),
            AssetSpec {
                symbol: sym.clone(),
                status: "active".to_owned(),
                tradable: true,
                marginable: risk_policy.allow_margin,
                shortable: risk_policy.allow_short,
                easy_to_borrow: risk_policy.allow_short,
                fractionable: false,
                asset_class: "us_equity".to_owned(),
                name: sym.clone(),
                overnight_tradable: false,
            },
        );
        if let Some(q) = snap.quotes.get(sym) {
            let last = fixed_from_f64_or_zero(q.last_price);
            spot_prices.insert(sym.clone(), last);
            live_quotes.insert(
                sym.clone(),
                LiveQuote {
                    symbol: sym.clone(),
                    bid_price: Some(fixed_from_f64_or_zero(q.bid)),
                    ask_price: Some(fixed_from_f64_or_zero(q.ask)),
                    last_price: Some(last),
                    timestamp_utc: Some(q.as_of_utc.clone()),
                },
            );
        } else if at_or_after_close {
            if let Some(bar) = dataset.bar_on(sym, decision_session) {
                let last = fixed_from_f64_or_zero(bar.close);
                let bid = bar.bid.unwrap_or(bar.close * (1.0 - half_spread_frac));
                let ask = bar.ask.unwrap_or(bar.close * (1.0 + half_spread_frac));
                spot_prices.insert(sym.clone(), last);
                live_quotes.insert(
                    sym.clone(),
                    LiveQuote {
                        symbol: sym.clone(),
                        bid_price: Some(fixed_from_f64_or_zero(bid)),
                        ask_price: Some(fixed_from_f64_or_zero(ask)),
                        last_price: Some(last),
                        timestamp_utc: Some(snap.as_of_utc.clone()),
                    },
                );
            }
        }
        if let Some(raw_pack) = snap.ground_truth.get(sym) {
            let mut scoped = raw_pack.clone();
            scope_ground_truth_pack(mandate, sym, &mut scoped);
            if let Some(spot) = scoped.spot_fixed() {
                spot_prices.entry(sym.clone()).or_insert(spot);
            }
            gt_packs.insert(sym.clone(), scoped);
        }
        match mandate {
            Mandate::LongTerm => {
                if let Some(card) = snap.desk_cards.get(sym) {
                    desk_cards.insert(sym.clone(), card.clone());
                }
            }
            Mandate::ShortTerm => {
                if let Some(card) = snap.tactical_cards.get(sym) {
                    desk_cards.insert(sym.clone(), card.clone());
                }
            }
        }
    }

    (live_quotes, spot_prices, asset_specs, gt_packs, desk_cards)
}

/// Derives explicit `instrument_inverse_flags` for every symbol in the closed, frozen
/// `dataset.manifest.universe` from `manifest.inverse_etfs` and snapshot ground-truth / card
/// metadata so Stage A's fail-closed `regime_policy` gate distinguishes inverse ETFs from
/// standard equities without treating known non-inverse universe equities as missing metadata.
pub fn build_instrument_inverse_flags(
    dataset: &DatasetPack,
    snap: &SessionSnapshot,
    gt_packs: &BTreeMap<String, GroundTruthPackProto>,
    desk_cards: &BTreeMap<String, Value>,
) -> BTreeMap<String, bool> {
    let manifest_inv: std::collections::BTreeSet<&str> = dataset
        .manifest
        .inverse_etfs
        .iter()
        .map(String::as_str)
        .collect();
    let mut flags = BTreeMap::new();
    for sym in &dataset.manifest.universe {
        let is_inv = if manifest_inv.contains(sym.as_str()) {
            true
        } else {
            let raw_card = snap
                .desk_cards
                .get(sym)
                .or_else(|| snap.tactical_cards.get(sym));
            quant_agent::regime_policy::is_inverse_etf_instrument(
                None,
                snap.ground_truth.get(sym).or_else(|| gt_packs.get(sym)),
                raw_card.or_else(|| desk_cards.get(sym)),
                None,
            )
            .unwrap_or(false)
        };
        flags.insert(sym.clone(), is_inv);
    }
    flags
}

pub fn resolve_template(spec: &str) -> Result<ParsedTemplate> {
    let trimmed = spec.trim();
    ensure!(!trimmed.is_empty(), "template spec must not be empty");
    let path = Path::new(trimmed);
    if trimmed.ends_with(".md") || trimmed.contains('/') || trimmed.contains('\\') {
        let raw = read_regular_text(path, MAX_DATASET_FILE_BYTES)
            .with_context(|| format!("failed reading template file `{}`", path.display()))?;
        return quant_agent::templates::parse_template_markdown(&raw)
            .with_context(|| format!("failed parsing template file `{}`", path.display()));
    }
    let slug = quant_agent::config::AgentConfig::normalize_template_slug(trimmed);
    match quant_agent::templates::get_bundled_template(&slug) {
        Some(tpl) => Ok(tpl),
        None => bail!("unknown bundled template `{trimmed}`"),
    }
}

pub fn simple_moving_average(values: &[f64], period: usize) -> Option<f64> {
    if values.len() < period || period == 0 {
        return None;
    }
    Some(values[values.len() - period..].iter().sum::<f64>() / period as f64)
}

pub fn wilder_rsi_14(closes: &[f64]) -> Option<f64> {
    const PERIOD: usize = 14;
    if closes.len() <= PERIOD {
        return None;
    }
    let (mut avg_gain, mut avg_loss) = (0.0, 0.0);
    for i in 1..=PERIOD {
        let d = closes[i] - closes[i - 1];
        if d > 0.0 {
            avg_gain += d;
        } else {
            avg_loss += -d;
        }
    }
    avg_gain /= PERIOD as f64;
    avg_loss /= PERIOD as f64;
    for i in (PERIOD + 1)..closes.len() {
        let d = closes[i] - closes[i - 1];
        avg_gain = (avg_gain * (PERIOD - 1) as f64 + d.max(0.0)) / PERIOD as f64;
        avg_loss = (avg_loss * (PERIOD - 1) as f64 + (-d).max(0.0)) / PERIOD as f64;
    }
    if avg_gain == 0.0 && avg_loss == 0.0 {
        return Some(50.0);
    }
    if avg_loss == 0.0 {
        return Some(100.0);
    }
    Some(100.0 - (100.0 / (1.0 + avg_gain / avg_loss)))
}

pub fn average_true_range_14(bars: &[&crate::dataset::HistoricalBar]) -> Option<f64> {
    const PERIOD: usize = 14;
    if bars.len() <= PERIOD {
        return None;
    }
    let mut trs = Vec::with_capacity(bars.len() - 1);
    for i in 1..bars.len() {
        let pc = bars[i - 1].close;
        let b = bars[i];
        trs.push(
            (b.high - b.low)
                .max((b.high - pc).abs())
                .max((b.low - pc).abs()),
        );
    }
    let mut atr: f64 = trs[..PERIOD].iter().sum::<f64>() / PERIOD as f64;
    for &tr in &trs[PERIOD..] {
        atr = (atr * (PERIOD - 1) as f64 + tr) / PERIOD as f64;
    }
    Some(atr)
}
