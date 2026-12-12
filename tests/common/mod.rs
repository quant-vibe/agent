//! Integration-test-only deterministic in-memory `TestBroker`.
//! Lives strictly under `tests/` and is never compiled into the production library or binary.

#![allow(dead_code)]

use async_trait::async_trait;
use chrono::Utc;
use quant_agent::broker::alpaca::parse_occ_option_symbol_full;
use quant_agent::broker::{
    AssetSpec, Broker, BrokerCapabilities, BrokerError, BrokerFill, DailyOrderStats, MarketClock,
    OpenOrder, OrderStatusSnapshot, OrderSubmission,
};
use quant_agent::decimal::FixedDecimal;
use quant_agent::permission::{MarketSession, ScheduleMode};
use quant_agent::risk::{AccountSnapshot, AssetType, OrderIntent, OrderSide, PositionSnapshot};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestPosition {
    symbol: String,
    asset_type: AssetType,
    quantity_nanos: i128,
    avg_cost_nanos: i128,
    mark_price_nanos: i128,
    option_type: Option<String>,
    strike_nanos: Option<i128>,
    expiration: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestBrokerState {
    starting_cash_nanos: i128,
    peak_equity_nanos: i128,
    cash_nanos: i128,
    realized_pnl_nanos: i128,
    positions: BTreeMap<String, TestPosition>,
    mark_prices_nanos: BTreeMap<String, i128>,
    fill_counter: u64,
    #[serde(default)]
    open_orders: Vec<OpenOrder>,
}

impl TestBrokerState {
    fn new(starting_cash: FixedDecimal) -> Self {
        let nanos = starting_cash.scaled_nanos();
        Self {
            starting_cash_nanos: nanos,
            peak_equity_nanos: nanos,
            cash_nanos: nanos,
            realized_pnl_nanos: 0,
            positions: BTreeMap::new(),
            mark_prices_nanos: BTreeMap::new(),
            fill_counter: 0,
            open_orders: Vec::new(),
        }
    }

    fn snapshot(&mut self) -> Result<AccountSnapshot, BrokerError> {
        let starting_cash = FixedDecimal::from_scaled_nanos(self.starting_cash_nanos);
        let cash = FixedDecimal::from_scaled_nanos(self.cash_nanos);
        let realized_pnl = FixedDecimal::from_scaled_nanos(self.realized_pnl_nanos);

        let mut total_mv = FixedDecimal::ZERO;
        let mut total_upl = FixedDecimal::ZERO;
        let mut positions = Vec::with_capacity(self.positions.len());

        for pos in self.positions.values() {
            let qty = FixedDecimal::from_scaled_nanos(pos.quantity_nanos);
            if qty.is_zero() {
                continue;
            }
            let avg_cost = FixedDecimal::from_scaled_nanos(pos.avg_cost_nanos);
            let mark_price = self
                .mark_prices_nanos
                .get(&pos.symbol)
                .map(|&n| FixedDecimal::from_scaled_nanos(n))
                .unwrap_or_else(|| FixedDecimal::from_scaled_nanos(pos.mark_price_nanos));

            let mult = pos.asset_type.contract_multiplier();
            let market_value = qty.checked_mul(mark_price)?.checked_mul(mult)?;
            let unrealized_pnl = mark_price
                .checked_sub(avg_cost)?
                .checked_mul(qty)?
                .checked_mul(mult)?;

            total_mv = total_mv.checked_add(market_value)?;
            total_upl = total_upl.checked_add(unrealized_pnl)?;

            positions.push(PositionSnapshot {
                symbol: pos.symbol.clone(),
                asset_type: pos.asset_type,
                quantity: qty,
                avg_cost,
                mark_price,
                market_value,
                unrealized_pnl,
                option_type: pos.option_type.clone(),
                strike: pos.strike_nanos.map(FixedDecimal::from_scaled_nanos),
                expiration: pos.expiration.clone(),
            });
        }

        let equity_nav = cash.checked_add(total_mv)?;
        let prev_peak = FixedDecimal::from_scaled_nanos(self.peak_equity_nanos);
        let peak = if equity_nav > prev_peak {
            self.peak_equity_nanos = equity_nav.scaled_nanos();
            equity_nav
        } else {
            prev_peak
        };

        let roi_pct = if starting_cash.is_positive() {
            FixedDecimal::pct_points(equity_nav.checked_sub(starting_cash)?, starting_cash)?
        } else {
            FixedDecimal::ZERO
        };

        let drawdown_pct = if peak.is_positive() && equity_nav < peak {
            FixedDecimal::pct_points(peak.checked_sub(equity_nav)?, peak)?
        } else {
            FixedDecimal::ZERO
        };

        Ok(AccountSnapshot {
            as_of_utc: Utc::now().to_rfc3339(),
            equity_nav,
            cash,
            buying_power: cash.max(FixedDecimal::ZERO),
            realized_pnl,
            unrealized_pnl: total_upl,
            roi_pct,
            drawdown_pct,
            positions,
            last_equity: starting_cash,
            non_marginable_buying_power: Some(cash.max(FixedDecimal::ZERO)),
            ..Default::default()
        })
    }
}

#[derive(Debug)]
pub struct TestBroker {
    state: Mutex<TestBrokerState>,
    state_path: Option<PathBuf>,
    read_only: bool,
    market_clock_override: Option<MarketClock>,
    non_overnight_symbols: BTreeSet<String>,
}

impl TestBroker {
    pub fn new(starting_cash_usd: f64, state_path: Option<PathBuf>) -> Result<Self, BrokerError> {
        let starting_cash = FixedDecimal::from_f64_checked(starting_cash_usd)?;
        let state = if let Some(ref path) = state_path {
            if path.exists() {
                let raw = fs::read_to_string(path)?;
                serde_json::from_str(&raw)?
            } else {
                TestBrokerState::new(starting_cash)
            }
        } else {
            TestBrokerState::new(starting_cash)
        };
        Ok(Self {
            state: Mutex::new(state),
            state_path,
            read_only: false,
            market_clock_override: None,
            non_overnight_symbols: BTreeSet::new(),
        })
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn with_market_clock(mut self, clock: MarketClock) -> Self {
        self.market_clock_override = Some(clock);
        self
    }

    pub fn with_overnight_tradable(mut self, symbol: &str, tradable: bool) -> Self {
        let canon = quant_agent::symbols::canonicalize_symbol(symbol);
        if !canon.is_empty() {
            if tradable {
                self.non_overnight_symbols.remove(&canon);
            } else {
                self.non_overnight_symbols.insert(canon);
            }
        }
        self
    }

    fn persist_state(path: &Path, state: &TestBrokerState) -> Result<(), BrokerError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let tmp_name = format!(
            ".{}.tmp-{}",
            path.file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("test_broker"),
            Uuid::new_v4()
        );
        let tmp_path = path.with_file_name(tmp_name);
        let serialized = serde_json::to_string_pretty(state)?;
        fs::write(&tmp_path, serialized)?;
        fs::rename(&tmp_path, path)?;
        Ok(())
    }
}

#[async_trait]
impl Broker for TestBroker {
    async fn get_account_snapshot(&self) -> Result<AccountSnapshot, BrokerError> {
        let mut guard = self.state.lock().await;
        let snap = guard.snapshot()?;
        if !self.read_only {
            if let Some(ref path) = self.state_path {
                Self::persist_state(path, &guard)?;
            }
        }
        Ok(snap)
    }

    async fn list_open_orders(&self) -> Result<Vec<OpenOrder>, BrokerError> {
        let guard = self.state.lock().await;
        Ok(guard.open_orders.clone())
    }

    async fn cancel_order(&self, broker_order_ref: &str) -> Result<(), BrokerError> {
        let mut guard = self.state.lock().await;
        guard
            .open_orders
            .retain(|o| o.broker_order_ref != broker_order_ref);
        if !self.read_only {
            if let Some(ref path) = self.state_path {
                Self::persist_state(path, &guard)?;
            }
        }
        Ok(())
    }

    async fn get_order_status(
        &self,
        broker_order_ref: &str,
    ) -> Result<OrderStatusSnapshot, BrokerError> {
        let guard = self.state.lock().await;
        if let Some(open) = guard
            .open_orders
            .iter()
            .find(|o| o.broker_order_ref == broker_order_ref)
        {
            return Ok(OrderStatusSnapshot {
                broker_order_ref: open.broker_order_ref.clone(),
                client_order_id: open.client_order_id.clone(),
                symbol: open.symbol.clone(),
                status: open.status.clone(),
                quantity: open.quantity,
                filled_quantity: open.filled_quantity,
                filled_avg_price: None,
                filled_at_utc: None,
            });
        }
        Ok(OrderStatusSnapshot {
            broker_order_ref: broker_order_ref.to_string(),
            client_order_id: String::new(),
            symbol: String::new(),
            status: "canceled".to_string(),
            quantity: FixedDecimal::ZERO,
            filled_quantity: FixedDecimal::ZERO,
            filled_avg_price: None,
            filled_at_utc: None,
        })
    }

    async fn get_market_clock(&self) -> Result<MarketClock, BrokerError> {
        if let Some(ref clk) = self.market_clock_override {
            return Ok(clk.clone());
        }
        let now = Utc::now().to_rfc3339();
        Ok(MarketClock::from_session(
            now.clone(),
            MarketSession::Regular,
            ScheduleMode::Hours23_5,
            now.clone(),
            now,
        ))
    }

    async fn get_asset_spec(&self, symbol: &str) -> Result<AssetSpec, BrokerError> {
        let sym = quant_agent::symbols::canonicalize_symbol(symbol);
        let is_option = parse_occ_option_symbol_full(&sym).is_some();
        let overnight_tradable = !is_option && !self.non_overnight_symbols.contains(&sym);
        Ok(AssetSpec {
            symbol: sym.clone(),
            status: "active".to_string(),
            tradable: true,
            marginable: true,
            shortable: true,
            easy_to_borrow: true,
            fractionable: !is_option,
            asset_class: if is_option {
                "us_option".to_string()
            } else {
                "us_equity".to_string()
            },
            name: sym,
            overnight_tradable,
        })
    }

    async fn get_daily_order_stats(
        &self,
        _session_start_utc: &str,
    ) -> Result<DailyOrderStats, BrokerError> {
        Ok(DailyOrderStats::default())
    }

    async fn list_recent_fills(
        &self,
        _agent_order_prefix: Option<&str>,
    ) -> Result<Vec<BrokerFill>, BrokerError> {
        Ok(Vec::new())
    }

    async fn update_mark_prices(&self, marks: &BTreeMap<String, FixedDecimal>) {
        let mut guard = self.state.lock().await;
        for (sym, &px) in marks {
            if px.is_positive() {
                let key = quant_agent::symbols::canonicalize_symbol(sym);
                guard.mark_prices_nanos.insert(key.clone(), px.scaled_nanos());
                if let Some(pos) = guard.positions.get_mut(&key) {
                    pos.mark_price_nanos = px.scaled_nanos();
                }
            }
        }
    }

    async fn submit_order(
        &self,
        order: &OrderIntent,
        spot_price: Option<FixedDecimal>,
    ) -> Result<OrderSubmission, BrokerError> {
        let mut guard = self.state.lock().await;
        let sym = quant_agent::symbols::canonicalize_symbol(&order.symbol);

        let ref_price = spot_price
            .or_else(|| {
                guard
                    .mark_prices_nanos
                    .get(&sym)
                    .map(|&n| FixedDecimal::from_scaled_nanos(n))
            })
            .or(order.limit_price)
            .filter(|p| p.is_positive())
            .ok_or_else(|| {
                BrokerError::OrderRejected(format!(
                    "no positive reference or limit price available for {sym}"
                ))
            })?;

        let slippage_bps = match order.asset_type {
            AssetType::Option => FixedDecimal::from_str_exact("0.005")?,
            AssetType::Equity | AssetType::Etf => FixedDecimal::from_str_exact("0.0005")?,
        };
        let mult = order.asset_type.contract_multiplier();

        let raw_fill_price = match order.side {
            OrderSide::Buy => {
                let slipped = ref_price.checked_mul(FixedDecimal::ONE.checked_add(slippage_bps)?)?;
                match order.limit_price {
                    Some(lim) if slipped > lim => lim,
                    _ => slipped,
                }
            }
            OrderSide::Sell => {
                let slipped = ref_price.checked_mul(FixedDecimal::ONE.checked_sub(slippage_bps)?)?;
                match order.limit_price {
                    Some(lim) if slipped < lim => lim,
                    _ => slipped,
                }
            }
        };

        let notional = order
            .quantity
            .checked_mul(raw_fill_price)?
            .checked_mul(mult)?;

        let fee = match order.asset_type {
            AssetType::Option => order
                .quantity
                .checked_mul(FixedDecimal::from_str_exact("0.65")?)?,
            AssetType::Equity | AssetType::Etf => FixedDecimal::ZERO,
        };

        let realized_pnl;
        let current_cash = FixedDecimal::from_scaled_nanos(guard.cash_nanos);

        match order.side {
            OrderSide::Buy => {
                let total_cost = notional.checked_add(fee)?;
                if total_cost > current_cash {
                    return Err(BrokerError::OrderRejected(format!(
                        "insufficient test cash: need {total_cost}, have {current_cash}"
                    )));
                }
                let new_cash = current_cash.checked_sub(total_cost)?;
                guard.cash_nanos = new_cash.scaled_nanos();

                if let Some(existing) = guard.positions.get_mut(&sym) {
                    let old_qty = FixedDecimal::from_scaled_nanos(existing.quantity_nanos);
                    let old_avg = FixedDecimal::from_scaled_nanos(existing.avg_cost_nanos);
                    let new_qty = old_qty.checked_add(order.quantity)?;
                    if new_qty.is_zero() {
                        if old_qty.is_negative() {
                            let cover_qty = order.quantity.min(old_qty.abs()?);
                            realized_pnl = old_avg
                                .checked_sub(raw_fill_price)?
                                .checked_mul(cover_qty)?
                                .checked_mul(mult)?
                                .checked_sub(fee)?;
                        } else {
                            realized_pnl = fee.neg()?;
                        }
                        guard.positions.remove(&sym);
                    } else if old_qty.is_positive() {
                        let weighted = old_qty
                            .checked_mul(old_avg)?
                            .checked_add(order.quantity.checked_mul(raw_fill_price)?)?;
                        let new_avg = weighted.checked_div(new_qty)?;
                        existing.quantity_nanos = new_qty.scaled_nanos();
                        existing.avg_cost_nanos = new_avg.scaled_nanos();
                        existing.mark_price_nanos = ref_price.scaled_nanos();
                        realized_pnl = fee.neg()?;
                    } else {
                        let cover_qty = order.quantity.min(old_qty.abs()?);
                        realized_pnl = old_avg
                            .checked_sub(raw_fill_price)?
                            .checked_mul(cover_qty)?
                            .checked_mul(mult)?
                            .checked_sub(fee)?;
                        existing.quantity_nanos = new_qty.scaled_nanos();
                        if new_qty.is_positive() {
                            existing.avg_cost_nanos = raw_fill_price.scaled_nanos();
                        }
                        existing.mark_price_nanos = ref_price.scaled_nanos();
                    }
                } else {
                    realized_pnl = fee.neg()?;
                    guard.positions.insert(
                        sym.clone(),
                        TestPosition {
                            symbol: sym.clone(),
                            asset_type: order.asset_type,
                            quantity_nanos: order.quantity.scaled_nanos(),
                            avg_cost_nanos: raw_fill_price.scaled_nanos(),
                            mark_price_nanos: ref_price.scaled_nanos(),
                            option_type: order.option_type.clone(),
                            strike_nanos: order.strike.map(FixedDecimal::scaled_nanos),
                            expiration: order.expiration.clone(),
                        },
                    );
                }
            }
            OrderSide::Sell => {
                let net_proceeds = notional.checked_sub(fee)?;
                let new_cash = current_cash.checked_add(net_proceeds)?;
                guard.cash_nanos = new_cash.scaled_nanos();

                if let Some(existing) = guard.positions.get_mut(&sym) {
                    let old_qty = FixedDecimal::from_scaled_nanos(existing.quantity_nanos);
                    let old_avg = FixedDecimal::from_scaled_nanos(existing.avg_cost_nanos);
                    let new_qty = old_qty.checked_sub(order.quantity)?;
                    if old_qty.is_positive() {
                        let closed_qty = order.quantity.min(old_qty);
                        realized_pnl = raw_fill_price
                            .checked_sub(old_avg)?
                            .checked_mul(closed_qty)?
                            .checked_mul(mult)?
                            .checked_sub(fee)?;
                    } else {
                        realized_pnl = fee.neg()?;
                    }
                    if new_qty.is_zero() {
                        guard.positions.remove(&sym);
                    } else {
                        if old_qty.is_negative() {
                            let old_abs = old_qty.abs()?;
                            let new_abs = new_qty.abs()?;
                            let weighted = old_abs
                                .checked_mul(old_avg)?
                                .checked_add(order.quantity.checked_mul(raw_fill_price)?)?;
                            let new_avg = weighted.checked_div(new_abs)?;
                            existing.avg_cost_nanos = new_avg.scaled_nanos();
                        } else if new_qty.is_negative() {
                            existing.avg_cost_nanos = raw_fill_price.scaled_nanos();
                        }
                        existing.quantity_nanos = new_qty.scaled_nanos();
                        existing.mark_price_nanos = ref_price.scaled_nanos();
                    }
                } else {
                    realized_pnl = fee.neg()?;
                    guard.positions.insert(
                        sym.clone(),
                        TestPosition {
                            symbol: sym.clone(),
                            asset_type: order.asset_type,
                            quantity_nanos: order.quantity.neg()?.scaled_nanos(),
                            avg_cost_nanos: raw_fill_price.scaled_nanos(),
                            mark_price_nanos: ref_price.scaled_nanos(),
                            option_type: order.option_type.clone(),
                            strike_nanos: order.strike.map(FixedDecimal::scaled_nanos),
                            expiration: order.expiration.clone(),
                        },
                    );
                }
            }
        }

        if !realized_pnl.is_zero() {
            guard.realized_pnl_nanos = FixedDecimal::from_scaled_nanos(guard.realized_pnl_nanos)
                .checked_add(realized_pnl)?
                .scaled_nanos();
        }

        guard
            .mark_prices_nanos
            .insert(sym.clone(), ref_price.scaled_nanos());
        guard.fill_counter += 1;
        let broker_order_ref = format!("test-ord-{:06}", guard.fill_counter);

        let _ = guard.snapshot()?;
        if !self.read_only {
            if let Some(ref path) = self.state_path {
                Self::persist_state(path, &guard)?;
            }
        }

        Ok(OrderSubmission::Filled(Box::new(BrokerFill {
            client_fill_id: order.client_order_id.clone(),
            broker_order_ref,
            symbol: sym,
            asset_type: order.asset_type,
            side: order.side,
            order_type: order.order_type,
            quantity: order.quantity,
            fill_price: raw_fill_price,
            notional,
            fee,
            realized_pnl,
            option_type: order.option_type.clone(),
            strike: order.strike,
            expiration: order.expiration.clone(),
            executed_at_utc: Utc::now().to_rfc3339(),
            rationale: order.rationale.clone(),
        })))
    }

    async fn health_check(&self) -> Result<String, BrokerError> {
        let snap = self.get_account_snapshot().await?;
        Ok(format!(
            "test_broker (equity={}, cash={}, positions={})",
            snap.equity_nav,
            snap.cash,
            snap.positions.len()
        ))
    }

    fn capabilities(&self) -> BrokerCapabilities {
        BrokerCapabilities {
            supports_equities: true,
            supports_options: true,
            supports_short: true,
            supports_fractional: true,
            supports_extended_hours: true,
            supports_bracket_orders: true,
            supports_oco_orders: true,
            supports_replace: false,
            max_client_order_id_len: 128,
            dotted_share_class_symbols: true,
        }
    }

    fn format_symbol(&self, symbol: &str) -> String {
        quant_agent::symbols::canonicalize_symbol(symbol)
    }

    fn validate_order_for_broker(
        &self,
        order: &OrderIntent,
        _snapshot: &AccountSnapshot,
    ) -> Result<(), String> {
        if quant_agent::symbols::canonicalize_symbol(&order.symbol).is_empty() {
            return Err("test_broker order symbol cannot be empty".into());
        }
        if !order.quantity.is_positive() {
            return Err("test_broker order quantity must be strictly positive".into());
        }
        Ok(())
    }

    fn is_simulated(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "test_broker"
    }
}
