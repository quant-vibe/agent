//! Minimal in-memory `MockBroker` test double compiled strictly under `#[cfg(test)]`.
//! Never compiled into production library or binary targets.

use crate::broker::alpaca::parse_occ_option_symbol_full;
use crate::broker::{
    AssetSpec, Broker, BrokerCapabilities, BrokerError, BrokerFill, DailyOrderStats, MarketClock,
    OpenOrder, OrderStatusSnapshot, OrderSubmission,
};
use crate::decimal::FixedDecimal;
use crate::permission::{MarketSession, ScheduleMode};
use crate::risk::{AccountSnapshot, OrderIntent, OrderSide, PositionSnapshot};
use async_trait::async_trait;
use chrono::Utc;
use std::collections::BTreeMap;
use tokio::sync::Mutex;

#[derive(Debug, Default)]
struct MockState {
    cash_nanos: i128,
    positions: BTreeMap<String, PositionSnapshot>,
    fill_counter: u64,
}

#[derive(Debug)]
pub(crate) struct MockBroker {
    state: Mutex<MockState>,
    market_clock_override: Option<MarketClock>,
}

impl MockBroker {
    pub(crate) fn new(starting_cash_usd: f64) -> Self {
        let starting_cash =
            FixedDecimal::from_f64_checked(starting_cash_usd).unwrap_or(FixedDecimal::ZERO);
        Self {
            state: Mutex::new(MockState {
                cash_nanos: starting_cash.scaled_nanos(),
                positions: BTreeMap::new(),
                fill_counter: 0,
            }),
            market_clock_override: None,
        }
    }

    pub(crate) fn with_market_clock(mut self, clock: MarketClock) -> Self {
        self.market_clock_override = Some(clock);
        self
    }
}

#[async_trait]
impl Broker for MockBroker {
    async fn get_account_snapshot(&self) -> Result<AccountSnapshot, BrokerError> {
        let guard = self.state.lock().await;
        let cash = FixedDecimal::from_scaled_nanos(guard.cash_nanos);
        let positions: Vec<PositionSnapshot> = guard.positions.values().cloned().collect();
        let mut total_mv = FixedDecimal::ZERO;
        for pos in &positions {
            total_mv = total_mv.checked_add(pos.market_value)?;
        }
        let equity_nav = cash.checked_add(total_mv)?;
        Ok(AccountSnapshot {
            as_of_utc: Utc::now().to_rfc3339(),
            equity_nav,
            cash,
            buying_power: cash.max(FixedDecimal::ZERO),
            positions,
            last_equity: equity_nav,
            non_marginable_buying_power: Some(cash.max(FixedDecimal::ZERO)),
            ..Default::default()
        })
    }

    async fn list_open_orders(&self) -> Result<Vec<OpenOrder>, BrokerError> {
        Ok(Vec::new())
    }

    async fn cancel_order(&self, _broker_order_ref: &str) -> Result<(), BrokerError> {
        Ok(())
    }

    async fn get_order_status(
        &self,
        broker_order_ref: &str,
    ) -> Result<OrderStatusSnapshot, BrokerError> {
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
        let sym = crate::symbols::canonicalize_symbol(symbol);
        let is_option = parse_occ_option_symbol_full(&sym).is_some();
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
            overnight_tradable: !is_option,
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

    async fn submit_order(
        &self,
        order: &OrderIntent,
        spot_price: Option<FixedDecimal>,
    ) -> Result<OrderSubmission, BrokerError> {
        let mut guard = self.state.lock().await;
        let sym = crate::symbols::canonicalize_symbol(&order.symbol);
        let fill_price = spot_price
            .or(order.limit_price)
            .filter(|p| p.is_positive())
            .ok_or_else(|| {
                BrokerError::OrderRejected(format!("no positive reference price for {sym}"))
            })?;
        let mult = order.asset_type.contract_multiplier();
        let notional = order.quantity.checked_mul(fill_price)?.checked_mul(mult)?;
        let cash = FixedDecimal::from_scaled_nanos(guard.cash_nanos);
        match order.side {
            OrderSide::Buy => {
                guard.cash_nanos = cash.checked_sub(notional)?.scaled_nanos();
                guard.positions.insert(
                    sym.clone(),
                    PositionSnapshot {
                        symbol: sym.clone(),
                        asset_type: order.asset_type,
                        quantity: order.quantity,
                        avg_cost: fill_price,
                        mark_price: fill_price,
                        market_value: notional,
                        unrealized_pnl: FixedDecimal::ZERO,
                        option_type: order.option_type.clone(),
                        strike: order.strike,
                        expiration: order.expiration.clone(),
                    },
                );
            }
            OrderSide::Sell => {
                guard.cash_nanos = cash.checked_add(notional)?.scaled_nanos();
                guard.positions.remove(&sym);
            }
        }
        guard.fill_counter += 1;
        Ok(OrderSubmission::Filled(Box::new(BrokerFill {
            client_fill_id: order.client_order_id.clone(),
            broker_order_ref: format!("mock-{:06}", guard.fill_counter),
            symbol: sym,
            asset_type: order.asset_type,
            side: order.side,
            order_type: order.order_type,
            quantity: order.quantity,
            fill_price,
            notional,
            fee: FixedDecimal::ZERO,
            realized_pnl: FixedDecimal::ZERO,
            option_type: order.option_type.clone(),
            strike: order.strike,
            expiration: order.expiration.clone(),
            executed_at_utc: Utc::now().to_rfc3339(),
            rationale: order.rationale.clone(),
        })))
    }

    async fn health_check(&self) -> Result<String, BrokerError> {
        Ok("mock_broker".to_string())
    }

    fn capabilities(&self) -> BrokerCapabilities {
        BrokerCapabilities::default()
    }

    fn is_simulated(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "mock_broker"
    }
}
