//! Deterministic opposite-side wash-trade cross guard (always-ON) and IRS 30-day wash-sale
//! advisory realized-loss guideline (`warn` default | `off`; legacy `block` maps to `warn`).

use crate::broker::alpaca::parse_occ_option_symbol_full;
use crate::broker::{BrokerFill, OpenOrder};
use crate::decimal::FixedDecimal;
use crate::risk::{AssetType, OrderIntent, OrderSide, OrderType};
use crate::symbols::{canonicalize_occ_underlying_root, canonicalize_symbol, same_underlying, symbols_equal};
use chrono::{DateTime, Days, NaiveDate, Utc};
use chrono_tz::America::New_York;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// IRS Section 1091 wash-sale window in calendar days before and after the losing closing sale date.
/// (61-day window: 30 days preceding, sale day 0, and 30 days following; Day 31 = first safe re-entry date.)
pub const IRS_WASH_SALE_WINDOW_DAYS: i64 = 30;

/// Configurable IRS 30-day wash-sale advisory mode.
///
/// The IRS Section 1091 30-day wash-sale rule is treated strictly as a non-blocking tax-deferral
/// guideline (`Warn` default | `Off`; legacy `Block` configs remain parseable for wire
/// compatibility and are downgraded to advisory warning behavior so profitable entries are never
/// rejected). The separate opposite-side wash-trade (self-trade) cross guard stays always-ON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WashSalePolicy {
    /// Legacy wire value; accepted for backwards config compatibility and normalized to advisory `Warn`.
    Block,
    /// Allow orders while surfacing active cooldowns as a tax-deferral guideline in `CycleContext` / AI prompt.
    #[default]
    Warn,
    /// UI-only informational tracking: never provided to AI prompts or evaluated during trade decisions.
    Info,
    /// Disabled (do not surface advisory wash-sale cooldown guidelines).
    Off,
}

impl Serialize for WashSalePolicy {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl WashSalePolicy {
    /// Normalize legacy `Block` to advisory `Warn` so prompts and telemetry never advertise a hard block.
    #[inline]
    pub fn effective(self) -> Self {
        match self {
            Self::Block | Self::Warn => Self::Warn,
            Self::Info => Self::Info,
            Self::Off => Self::Off,
        }
    }

    /// `true` only when wash-sale hints should be exposed to the AI prompt / Stage A warnings.
    #[inline]
    pub fn surfaces_to_ai(self) -> bool {
        matches!(self.effective(), Self::Warn)
    }

    pub fn as_str(self) -> &'static str {
        match self.effective() {
            Self::Block | Self::Warn => "warn",
            Self::Info => "info",
            Self::Off => "off",
        }
    }

    pub fn parse_str(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "block" => Ok(Self::Block),
            "warn" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "off" => Ok(Self::Off),
            other => Err(format!(
                "invalid wash_sale_policy {other:?}; expected \"block\", \"warn\", \"info\", or \"off\""
            )),
        }
    }

    #[inline]
    pub fn strictness_rank(self) -> u8 {
        match self.effective() {
            Self::Off => 0,
            Self::Info => 1,
            Self::Warn | Self::Block => 2,
        }
    }

    /// Return the stricter normalized advisory policy (`Warn > Off`; legacy `Block` maps to `Warn`).
    #[inline]
    pub fn stricter(self, other: Self) -> Self {
        let a = self.effective();
        let b = other.effective();
        if a.strictness_rank() >= b.strictness_rank() {
            a
        } else {
            b
        }
    }
}

/// Durable realized-loss close record persisted in `AgentRuntimeState` and merged with live broker
/// fill history on every cycle (survives restarts, DB wipes, and corrupt state quarantine).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WashSaleLossRecord {
    pub symbol: String,
    pub underlying: String,
    #[serde(default)]
    pub is_call_option: bool,
    #[serde(default)]
    pub is_put_option: bool,
    pub fill_id: String,
    pub loss_executed_at_utc: String,
    pub realized_pnl: FixedDecimal,
}

/// Active IRS 30-day wash-sale cooldown surfaced to Stage A risk checks and AI prompts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WashSaleCooldown {
    pub symbol: String,
    pub underlying: String,
    pub is_call_option: bool,
    pub is_put_option: bool,
    pub last_loss_date_utc: String,
    /// US Eastern (`America/New_York`) calendar date of the losing close (`YYYY-MM-DD`).
    pub loss_date_et: String,
    /// First US Eastern calendar date safe for re-entry (`loss_date_et + 31 days`, `YYYY-MM-DD`).
    pub safe_reentry_date: String,
    pub realized_loss: FixedDecimal,
}

fn classify_symbol(raw_symbol: &str, asset_type_hint: Option<AssetType>) -> (String, String, bool, bool) {
    let canonical = canonicalize_symbol(raw_symbol);
    if let Some((root, opt_type, _, _)) = parse_occ_option_symbol_full(&canonical) {
        let underlying = canonicalize_occ_underlying_root(&root);
        let is_call = opt_type.eq_ignore_ascii_case("CALL");
        let is_put = opt_type.eq_ignore_ascii_case("PUT");
        return (canonical, underlying, is_call, is_put);
    }
    if asset_type_hint == Some(AssetType::Option) {
        return (canonical.clone(), canonical, false, false);
    }
    let underlying = canonicalize_occ_underlying_root(&canonical);
    (canonical, underlying, false, false)
}

fn parse_utc_timestamp_with_kind(raw: &str) -> Option<(DateTime<Utc>, Option<NaiveDate>)> {
    let clean = raw.trim();
    if clean.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(clean) {
        return Some((dt.with_timezone(&Utc), None));
    }
    if let Ok(d) = NaiveDate::parse_from_str(clean, "%Y-%m-%d") {
        // Anchor to 16:00 UTC (midday ET in both EST and EDT) so UTC->ET conversion
        // always stays on calendar date `d`; date-only callers compare against `d`
        // directly so same-day timestamps before 16:00 UTC are not dropped as future.
        let dt = d
            .and_hms_opt(16, 0, 0)
            .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))?;
        return Some((dt, Some(d)));
    }
    None
}

#[derive(Clone, Copy)]
struct OpenLot {
    qty: FixedDecimal,
    price: FixedDecimal,
    acquired_date_et: NaiveDate,
}

#[derive(Default)]
struct FifoReplayState {
    long_lots: BTreeMap<String, VecDeque<OpenLot>>,
    short_lots: BTreeMap<String, VecDeque<OpenLot>>,
    losses: Vec<WashSaleLossRecord>,
}

fn replay_fills_fifo(fills: &[BrokerFill], max_date_et: Option<NaiveDate>) -> FifoReplayState {
    #[derive(Clone)]
    struct TimedFill<'a> {
        date_et: NaiveDate,
        is_exact: bool,
        ts: DateTime<Utc>,
        side_rank: u8,
        fill: &'a BrokerFill,
    }

    let mut seen_fill_ids: BTreeSet<&str> = BTreeSet::new();
    let mut ordered: Vec<TimedFill<'_>> = fills
        .iter()
        .filter_map(|f| {
            let cid = f.client_fill_id.trim();
            if !cid.is_empty() && !seen_fill_ids.insert(cid) {
                return None;
            }
            let (ts, date_only) = parse_utc_timestamp_with_kind(&f.executed_at_utc)?;
            let date_et = date_only.unwrap_or_else(|| ts.with_timezone(&New_York).date_naive());
            if let Some(cutoff) = max_date_et {
                if date_et > cutoff {
                    return None;
                }
            }
            if !f.quantity.is_positive() || f.fill_price.is_negative() {
                return None;
            }
            let side_rank = match f.side {
                OrderSide::Buy => 0,
                OrderSide::Sell => 1,
            };
            Some(TimedFill {
                date_et,
                is_exact: date_only.is_none(),
                ts,
                side_rank,
                fill: f,
            })
        })
        .collect();

    ordered.sort_by(|a, b| {
        a.date_et
            .cmp(&b.date_et)
            .then_with(|| a.is_exact.cmp(&b.is_exact))
            .then_with(|| a.ts.cmp(&b.ts))
            .then_with(|| a.side_rank.cmp(&b.side_rank))
            .then_with(|| a.fill.client_fill_id.cmp(&b.fill.client_fill_id))
    });

    let mut state = FifoReplayState::default();

    for item in ordered {
        let f = item.fill;
        let (canonical, underlying, is_call, is_put) = classify_symbol(&f.symbol, Some(f.asset_type));
        if canonical.is_empty() {
            continue;
        }
        let mult = if f.asset_type == AssetType::Option || is_call || is_put {
            FixedDecimal::HUNDRED
        } else {
            FixedDecimal::ONE
        };
        let fill_id = if f.client_fill_id.trim().is_empty() {
            f.broker_order_ref.clone()
        } else {
            f.client_fill_id.clone()
        };
        let loss_ts_str = if item.is_exact {
            item.ts.to_rfc3339()
        } else {
            item.date_et.format("%Y-%m-%d").to_string()
        };

        match f.side {
            OrderSide::Buy => {
                // First cover any open short lots FIFO (IRC §1091(e)) so short-cover buys
                // never leak into `long_lots` and fabricate phantom losses on later sells.
                let mut matched_any = false;
                let mut rem = f.quantity;
                let mut realized = FixedDecimal::ZERO;

                if let Some(queue) = state.short_lots.get_mut(&canonical) {
                    while rem.is_positive() {
                        let Some(mut lot) = queue.pop_front() else {
                            break;
                        };
                        let matched = rem.min(lot.qty);
                        matched_any = true;
                        if let Ok(diff) = lot.price.checked_sub(f.fill_price) {
                            if let Ok(pnl_unit) = diff.checked_mul(matched) {
                                if let Ok(pnl_usd) = pnl_unit.checked_mul(mult) {
                                    realized = realized.saturating_add(pnl_usd);
                                }
                            }
                        }
                        rem = rem.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                        lot.qty = lot.qty.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                        if lot.qty.is_positive() {
                            queue.push_front(lot);
                        }
                    }
                }

                let effective_pnl = if matched_any && rem.is_zero() {
                    realized
                } else if matched_any {
                    if f.realized_pnl.is_negative() {
                        f.realized_pnl.min(realized)
                    } else {
                        realized
                    }
                } else {
                    f.realized_pnl
                };
                if effective_pnl.is_negative() {
                    state.losses.push(WashSaleLossRecord {
                        symbol: canonical.clone(),
                        underlying,
                        is_call_option: is_call,
                        is_put_option: is_put,
                        fill_id,
                        loss_executed_at_utc: loss_ts_str,
                        realized_pnl: effective_pnl,
                    });
                }

                // Only treat remaining shares as a new long lot when the fill did not report
                // a closing broker `realized_pnl` (otherwise a pre-window short cover would
                // pollute `long_lots`).
                if rem.is_positive() && f.realized_pnl.is_zero() {
                    state
                        .long_lots
                        .entry(canonical)
                        .or_default()
                        .push_back(OpenLot {
                            qty: rem,
                            price: f.fill_price,
                            acquired_date_et: item.date_et,
                        });
                }
            }
            OrderSide::Sell => {
                let mut matched_any = false;
                let mut rem = f.quantity;
                let mut realized = FixedDecimal::ZERO;

                if let Some(queue) = state.long_lots.get_mut(&canonical) {
                    while rem.is_positive() {
                        let Some(mut lot) = queue.pop_front() else {
                            break;
                        };
                        let matched = rem.min(lot.qty);
                        matched_any = true;
                        if let Ok(diff) = f.fill_price.checked_sub(lot.price) {
                            if let Ok(pnl_unit) = diff.checked_mul(matched) {
                                if let Ok(pnl_usd) = pnl_unit.checked_mul(mult) {
                                    realized = realized.saturating_add(pnl_usd);
                                }
                            }
                        }
                        rem = rem.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                        lot.qty = lot.qty.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                        if lot.qty.is_positive() {
                            queue.push_front(lot);
                        }
                    }
                }

                // If any (or all) opening lots fell outside the fetched window, honor explicit
                // negative broker realized_pnl so a net losing close is never masked as a gain.
                let effective_pnl = if matched_any && rem.is_zero() {
                    realized
                } else if matched_any {
                    if f.realized_pnl.is_negative() {
                        f.realized_pnl.min(realized)
                    } else {
                        realized
                    }
                } else {
                    f.realized_pnl
                };
                if effective_pnl.is_negative() {
                    state.losses.push(WashSaleLossRecord {
                        symbol: canonical.clone(),
                        underlying,
                        is_call_option: is_call,
                        is_put_option: is_put,
                        fill_id,
                        loss_executed_at_utc: loss_ts_str,
                        realized_pnl: effective_pnl,
                    });
                }

                // Track remaining shares as an open short lot only when broker `realized_pnl`
                // is zero (an explicit non-zero `realized_pnl` signals a pre-window long close).
                if rem.is_positive() && f.realized_pnl.is_zero() {
                    state
                        .short_lots
                        .entry(canonical)
                        .or_default()
                        .push_back(OpenLot {
                            qty: rem,
                            price: f.fill_price,
                            acquired_date_et: item.date_et,
                        });
                }
            }
        }
    }

    state
}

fn symbols_substantially_identical(
    a_sym: &str,
    a_asset_type: Option<AssetType>,
    a_underlying_override: Option<&str>,
    a_call_override: Option<bool>,
    a_put_override: Option<bool>,
    b_sym: &str,
    b_asset_type: Option<AssetType>,
) -> bool {
    if symbols_equal(a_sym, b_sym) {
        return true;
    }
    let (_, a_und_parsed, a_call_parsed, a_put_parsed) = classify_symbol(a_sym, a_asset_type);
    let a_und = a_underlying_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(canonicalize_occ_underlying_root)
        .unwrap_or(a_und_parsed);
    let a_call = a_call_override.unwrap_or(a_call_parsed);
    let a_put = a_put_override.unwrap_or(a_put_parsed);
    let a_is_equity = a_asset_type != Some(AssetType::Option) && !a_call && !a_put;

    let (_, b_und, b_call, b_put) = classify_symbol(b_sym, b_asset_type);
    let b_is_equity = b_asset_type != Some(AssetType::Option) && !b_call && !b_put;

    if (a_is_equity || a_call) && (b_is_equity || b_call) {
        return same_underlying(&a_und, &b_und);
    }
    false
}

/// A remaining open replacement lot acquired within the preceding 30 calendar days
/// (`[loss_date_et - 30, loss_date_et]`) under IRC §1091(a).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrecedingWashSaleLot {
    pub symbol: String,
    pub quantity: FixedDecimal,
    pub acquired_date_et: NaiveDate,
}

/// Finds unconsumed replacement lots acquired in the preceding 30-day IRC §1091(a) window
/// (`[loss_date_et - 30, loss_date_et]`) for a losing sale of `(loss_symbol, loss_asset_type)`.
/// Pass `pending_close_qty > 0` when evaluating a proposed sale not yet present in `fills` so
/// FIFO-closed shares are excluded before checking remaining replacement lots; pass `ZERO` when
/// the losing sale fill is already recorded in `fills`.
pub fn find_preceding_30d_replacement_lots(
    fills: &[BrokerFill],
    loss_symbol: &str,
    loss_asset_type: AssetType,
    loss_date_et: NaiveDate,
    pending_close_qty: FixedDecimal,
) -> Vec<PrecedingWashSaleLot> {
    let mut state = replay_fills_fifo(fills, Some(loss_date_et));
    let loss_canon = canonicalize_symbol(loss_symbol);
    if pending_close_qty.is_positive() {
        let mut rem = pending_close_qty;
        if let Some(queue) = state.long_lots.get_mut(&loss_canon) {
            while rem.is_positive() {
                let Some(mut lot) = queue.pop_front() else {
                    break;
                };
                let matched = rem.min(lot.qty);
                rem = rem.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                lot.qty = lot.qty.checked_sub(matched).unwrap_or(FixedDecimal::ZERO);
                if lot.qty.is_positive() {
                    queue.push_front(lot);
                }
            }
        }
    }

    let mut matches = Vec::new();
    for (lot_sym, queue) in state.long_lots {
        let lot_asset_hint = if parse_occ_option_symbol_full(&lot_sym).is_some() {
            Some(AssetType::Option)
        } else {
            None
        };
        if !symbols_substantially_identical(
            loss_symbol,
            Some(loss_asset_type),
            None,
            None,
            None,
            &lot_sym,
            lot_asset_hint,
        ) {
            continue;
        }
        for lot in queue {
            if !lot.qty.is_positive() {
                continue;
            }
            let days_before = (loss_date_et - lot.acquired_date_et).num_days();
            if (0..=IRS_WASH_SALE_WINDOW_DAYS).contains(&days_before) {
                matches.push(PrecedingWashSaleLot {
                    symbol: lot_sym.clone(),
                    quantity: lot.qty,
                    acquired_date_et: lot.acquired_date_et,
                });
            }
        }
    }
    matches
}

/// Returns `true` when `fills` leaves an unconsumed substantially identical replacement lot
/// acquired within the 30 calendar days preceding `loss_date_et` (IRC §1091(a)).
pub fn has_preceding_30d_replacement_lot(
    fills: &[BrokerFill],
    loss_symbol: &str,
    loss_asset_type: AssetType,
    loss_date_et: NaiveDate,
) -> bool {
    !find_preceding_30d_replacement_lots(
        fills,
        loss_symbol,
        loss_asset_type,
        loss_date_et,
        FixedDecimal::ZERO,
    )
    .is_empty()
}

/// Reconstruct realized-loss closing trades from chronological [`BrokerFill`] history via separate
/// long and short FIFO lot matching (deduplicated by `client_fill_id`, falling back to explicit
/// negative `fill.realized_pnl` when the opening lot fell outside the fetched broker fill window).
pub fn extract_realized_loss_records_from_fills(fills: &[BrokerFill]) -> Vec<WashSaleLossRecord> {
    replay_fills_fifo(fills, None).losses
}

/// Reconstruct active IRS 30-day wash-sale cooldowns from live broker fill history + local ledger
/// as of `now_utc`.
pub fn reconstruct_wash_sale_cooldowns(
    fills: &[BrokerFill],
    persisted_losses: &[WashSaleLossRecord],
    now_utc: DateTime<Utc>,
) -> Vec<WashSaleCooldown> {
    let mut combined = extract_realized_loss_records_from_fills(fills);
    combined.extend(persisted_losses.iter().cloned());

    type CooldownKey = (String, String, bool, bool);
    type SortStamp = (NaiveDate, bool, DateTime<Utc>);
    let today_et = now_utc.with_timezone(&New_York).date_naive();
    let mut latest_by_key: BTreeMap<CooldownKey, (SortStamp, WashSaleCooldown)> = BTreeMap::new();

    for ev in combined {
        if !ev.realized_pnl.is_negative() {
            continue;
        }
        let Some((loss_dt, date_only)) = parse_utc_timestamp_with_kind(&ev.loss_executed_at_utc)
        else {
            continue;
        };
        let sale_date_et = match date_only {
            Some(d) => {
                if d > today_et {
                    continue;
                }
                d
            }
            None => {
                if loss_dt > now_utc {
                    continue;
                }
                loss_dt.with_timezone(&New_York).date_naive()
            }
        };
        let days_elapsed = (today_et - sale_date_et).num_days();
        if !(0..=IRS_WASH_SALE_WINDOW_DAYS).contains(&days_elapsed) {
            continue;
        }
        let safe_reentry = sale_date_et
            .checked_add_days(Days::new((IRS_WASH_SALE_WINDOW_DAYS + 1) as u64))
            .unwrap_or(sale_date_et);

        let (sym, parsed_underlying, parsed_call, parsed_put) = classify_symbol(&ev.symbol, None);
        if sym.is_empty() {
            continue;
        }
        let underlying_trimmed = ev.underlying.trim();
        let underlying = if !underlying_trimmed.is_empty() {
            canonicalize_occ_underlying_root(underlying_trimmed)
        } else {
            parsed_underlying
        };
        let (is_call, is_put) = if ev.is_call_option || ev.is_put_option {
            (ev.is_call_option, ev.is_put_option)
        } else {
            (parsed_call, parsed_put)
        };
        let loss_asset_type = if is_call || is_put {
            AssetType::Option
        } else {
            AssetType::Equity
        };
        if !fills.is_empty()
            && has_preceding_30d_replacement_lot(fills, &sym, loss_asset_type, sale_date_et)
        {
            tracing::warn!(
                symbol = %sym,
                loss_date_et = %sale_date_et,
                realized_loss = %ev.realized_pnl,
                "advisory IRC §1091(a): unconsumed replacement lot acquired within preceding 30 days of realized loss"
            );
        }
        let key = (sym.clone(), underlying.clone(), is_call, is_put);
        let stamp: SortStamp = (sale_date_et, date_only.is_none(), loss_dt);
        let cooldown = WashSaleCooldown {
            symbol: sym,
            underlying,
            is_call_option: is_call,
            is_put_option: is_put,
            last_loss_date_utc: loss_dt.to_rfc3339(),
            loss_date_et: sale_date_et.format("%Y-%m-%d").to_string(),
            safe_reentry_date: safe_reentry.format("%Y-%m-%d").to_string(),
            realized_loss: ev.realized_pnl,
        };
        match latest_by_key.get(&key) {
            Some((prev_stamp, _)) if *prev_stamp >= stamp => {}
            _ => {
                latest_by_key.insert(key, (stamp, cooldown));
            }
        }
    }

    latest_by_key.into_values().map(|(_, c)| c).collect()
}

/// Returns `true` when an opening `BUY` / `BUY_TO_OPEN` on `(order_symbol, order_asset_type)`
/// triggers an IRS 30-day wash sale against `cooldown` (exact symbol OR underlying <-> CALL option).
pub fn wash_sale_matches_order(
    order_symbol: &str,
    order_asset_type: AssetType,
    cooldown: &WashSaleCooldown,
) -> bool {
    let cd_asset_hint = if cooldown.is_call_option || cooldown.is_put_option {
        Some(AssetType::Option)
    } else {
        Some(AssetType::Equity)
    };
    symbols_substantially_identical(
        &cooldown.symbol,
        cd_asset_hint,
        Some(&cooldown.underlying),
        Some(cooldown.is_call_option),
        Some(cooldown.is_put_option),
        order_symbol,
        Some(order_asset_type),
    )
}

/// Always-ON opposite-side wash-trade cross guard.
///
/// Inspects live broker open orders for the same canonical symbol (and exact OCC option contract)
/// and rejects fail-closed with a descriptive conflict message whenever submitting `order` would
/// cross or risk self-matching an opposite-side resting order.
pub fn check_opposite_side_wash_trade_conflict(
    order: &OrderIntent,
    open_orders: &[OpenOrder],
) -> Option<String> {
    let order_sym = canonicalize_symbol(&order.symbol);
    if order_sym.is_empty() || open_orders.is_empty() {
        return None;
    }

    for open in open_orders {
        if !open.remaining_quantity.is_positive() {
            continue;
        }
        if !symbols_equal(&open.symbol, &order_sym) {
            continue;
        }
        if open.side == order.side {
            continue;
        }

        // Market / Stop / StopLimit on either side conflicts with any opposite-side resting order.
        if order.order_type != OrderType::Limit || open.order_type != OrderType::Limit {
            return Some(format!(
                "new {} {} order on {} conflicts with resting opposite-side {} {} order {} (cancel conflicting order first to avoid broker wash-trade rejection)",
                order.side.as_wire_str(),
                order.order_type.as_wire_str(),
                order_sym,
                open.side.as_wire_str(),
                open.order_type.as_wire_str(),
                open.broker_order_ref
            ));
        }

        match (order.side, order.limit_price, open.limit_price) {
            (OrderSide::Buy, Some(buy_px), Some(sell_px)) if buy_px >= sell_px => {
                return Some(format!(
                    "new BUY limit ({buy_px}) on {order_sym} crosses/matches resting SELL limit ({sell_px}) on order {} (wash-trade cross conflict)",
                    open.broker_order_ref
                ));
            }
            (OrderSide::Sell, Some(sell_px), Some(buy_px)) if sell_px <= buy_px => {
                return Some(format!(
                    "new SELL limit ({sell_px}) on {order_sym} crosses/matches resting BUY limit ({buy_px}) on order {} (wash-trade cross conflict)",
                    open.broker_order_ref
                ));
            }
            (_, None, _) | (_, _, None) => {
                return Some(format!(
                    "new {} limit on {order_sym} conflicts with resting opposite-side {} order {} with unspecified limit price",
                    order.side.as_wire_str(),
                    open.side.as_wire_str(),
                    open.broker_order_ref
                ));
            }
            _ => {}
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn fd(s: &str) -> FixedDecimal {
        FixedDecimal::from_str_exact(s).unwrap()
    }

    fn mk_fill(id: &str, sym: &str, asset_type: AssetType, side: OrderSide, qty: &str, px: &str, ts: &str) -> BrokerFill {
        BrokerFill {
            client_fill_id: id.into(),
            broker_order_ref: format!("ord-{id}"),
            symbol: sym.into(),
            asset_type,
            side,
            order_type: OrderType::Limit,
            quantity: fd(qty),
            fill_price: fd(px),
            notional: fd(qty).checked_mul(fd(px)).unwrap(),
            fee: FixedDecimal::ZERO,
            realized_pnl: FixedDecimal::ZERO,
            option_type: None,
            strike: None,
            expiration: None,
            executed_at_utc: ts.into(),
            rationale: String::new(),
        }
    }

    #[test]
    fn wash_sale_policy_defaults_to_warn_and_normalizes_legacy_block() {
        assert_eq!(WashSalePolicy::default(), WashSalePolicy::Warn);
        assert_eq!(WashSalePolicy::parse_str("block"), Ok(WashSalePolicy::Block));
        assert_eq!(
            serde_json::from_str::<WashSalePolicy>("\"block\"").unwrap(),
            WashSalePolicy::Block
        );
        assert_eq!(WashSalePolicy::Block.as_str(), "warn");
        assert_eq!(serde_json::to_string(&WashSalePolicy::Block).unwrap(), "\"warn\"");
        assert_eq!(
            WashSalePolicy::Warn.stricter(WashSalePolicy::Block),
            WashSalePolicy::Warn
        );
        assert_eq!(
            WashSalePolicy::Block.stricter(WashSalePolicy::Off),
            WashSalePolicy::Warn
        );
        assert_eq!(
            WashSalePolicy::Off.stricter(WashSalePolicy::Warn),
            WashSalePolicy::Warn
        );
        assert_eq!(
            WashSalePolicy::Off.stricter(WashSalePolicy::Off),
            WashSalePolicy::Off
        );
        assert_eq!(
            WashSalePolicy::Off.stricter(WashSalePolicy::Info),
            WashSalePolicy::Info
        );
        assert_eq!(
            WashSalePolicy::Info.stricter(WashSalePolicy::Info),
            WashSalePolicy::Info
        );
        assert_eq!(
            WashSalePolicy::Info.stricter(WashSalePolicy::Warn),
            WashSalePolicy::Warn
        );
        assert!(!WashSalePolicy::Info.surfaces_to_ai());
        assert!(WashSalePolicy::Warn.surfaces_to_ai());
        assert!(WashSalePolicy::parse_str("info") == Ok(WashSalePolicy::Info));
        assert_eq!(WashSalePolicy::Info.as_str(), "info");
        assert!(WashSalePolicy::parse_str("invalid").is_err());
    }

    #[test]
    fn fifo_reconstruction_handles_30_day_window_call_equivalence_and_profitable_closes() {
        let fills = vec![
            mk_fill("b1", "NVDA", AssetType::Equity, OrderSide::Buy, "10", "140", "2026-06-01T14:00:00Z"),
            mk_fill("s1", "NVDA", AssetType::Equity, OrderSide::Sell, "10", "130", "2026-06-02T15:00:00Z"),
            mk_fill("b2", "MSFT", AssetType::Equity, OrderSide::Buy, "5", "400", "2026-06-01T14:00:00Z"),
            mk_fill("s2", "MSFT", AssetType::Equity, OrderSide::Sell, "5", "420", "2026-06-02T15:00:00Z"),
        ];

        let t10 = Utc.with_ymd_and_hms(2026, 6, 12, 15, 0, 0).unwrap();
        let active = reconstruct_wash_sale_cooldowns(&fills, &[], t10);
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].symbol, "NVDA");
        assert_eq!(active[0].safe_reentry_date, "2026-07-03");
        assert!(wash_sale_matches_order("NVDA", AssetType::Equity, &active[0]));
        assert!(wash_sale_matches_order("NVDA261218C00150000", AssetType::Option, &active[0]));
        assert!(!wash_sale_matches_order("NVDA261218P00120000", AssetType::Option, &active[0]));
        assert!(!wash_sale_matches_order("MSFT", AssetType::Equity, &active[0]));

        let t31 = Utc.with_ymd_and_hms(2026, 7, 3, 15, 0, 0).unwrap();
        assert!(reconstruct_wash_sale_cooldowns(&fills, &[], t31).is_empty());
    }

    #[test]
    fn wash_sale_handles_worthless_option_partial_fifo_and_short_cover_loss() {
        // 1. Worthless ($0.00) option expiration sell fill records full realized loss.
        let fills_opt = vec![
            mk_fill("ob1", "AAPL261218C00200000", AssetType::Option, OrderSide::Buy, "1", "2.50", "2026-06-01T14:00:00Z"),
            mk_fill("os1", "AAPL261218C00200000", AssetType::Option, OrderSide::Sell, "1", "0", "2026-06-05T20:00:00Z"),
        ];
        let opt_losses = extract_realized_loss_records_from_fills(&fills_opt);
        assert_eq!(opt_losses.len(), 1);
        assert_eq!(opt_losses[0].realized_pnl, FixedDecimal::from_str_exact("-250").unwrap());

        // 2. Partial FIFO match (only 5 of 10 shares in window gained, overall broker realized_pnl is negative).
        let mut partial_sell = mk_fill("ps1", "AMD", AssetType::Equity, OrderSide::Sell, "10", "110", "2026-06-05T15:00:00Z");
        partial_sell.realized_pnl = FixedDecimal::from_str_exact("-300").unwrap();
        let fills_partial = vec![
            mk_fill("pb1", "AMD", AssetType::Equity, OrderSide::Buy, "5", "100", "2026-06-01T14:00:00Z"),
            partial_sell,
        ];
        let partial_losses = extract_realized_loss_records_from_fills(&fills_partial);
        assert_eq!(partial_losses.len(), 1);
        assert_eq!(partial_losses[0].realized_pnl, FixedDecimal::from_str_exact("-300").unwrap());

        // 3. IRC §1091(e): closing short-sale BUY with negative broker realized_pnl records loss.
        let mut short_cover = mk_fill("sc1", "TSLA", AssetType::Equity, OrderSide::Buy, "10", "260", "2026-06-06T15:00:00Z");
        short_cover.realized_pnl = FixedDecimal::from_str_exact("-200").unwrap();
        let short_losses = extract_realized_loss_records_from_fills(&[short_cover]);
        assert_eq!(short_losses.len(), 1);
        assert_eq!(short_losses[0].symbol, "TSLA");
    }
}
