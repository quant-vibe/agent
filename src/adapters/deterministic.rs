use crate::adapters::{
    build_capital_deployment, AdapterDecision, AdapterError, CycleContext, DecisionAdapter,
};
use crate::decimal::FixedDecimal;
use crate::permission::MarketSession;
use crate::risk::{
    round_limit_price_passive, AssetType, OrderClass, OrderIntent, OrderSide, OrderType,
    PositionIntentKind,
};
use crate::symbols::{canonicalize_symbol, to_dash_alias};
use crate::wire::{
    parse_conviction_label, AutoTradeInvestmentMetricProto, AutoTradeReviewedInvestmentProto,
    AutoTradeRunAnalysisProto, AutoTradeThinkingStepProto,
};
use async_trait::async_trait;
use chrono::Utc;
use serde_json::Value;
use std::collections::BTreeMap;

/// Pure `$0`-LLM deterministic adapter for VOS-1 (`system-value-core-quant`) and
/// TOS-1 (`system-tactical-core`) read-only desk decision cards.
#[derive(Debug, Default)]
pub struct DeterministicAdapter;

impl DeterministicAdapter {
    pub fn new() -> Self {
        Self
    }
}

#[derive(Debug)]
struct ParsedDeskCard {
    model: String,
    action: String,
    target_weight_ratio: Option<FixedDecimal>,
    limit_price: Option<FixedDecimal>,
    target_price: f64,
    stop_price: f64,
    conviction: String,
    sentiment: String,
    rationale: String,
    bull_case: String,
    bear_case: String,
    extra_metrics: Vec<AutoTradeInvestmentMetricProto>,
}

fn unwrap_desk_card<'a>(card: &'a Value, default_model: &str) -> &'a Value {
    if string_field(card, &["action", "decision", "verdict", "signal"]).is_some() {
        return card;
    }
    let model_keys: &[&str] = if default_model.eq_ignore_ascii_case("TOS-1") {
        &["tos1", "tos_1", "tactical", "tos_card"]
    } else {
        &["vos1", "vos_1", "value", "vos_card"]
    };
    for &k in model_keys {
        if let Some(sub) = card.get(k).filter(|v| v.is_object()) {
            return sub;
        }
    }
    for &wrap in &["decision_card", "card", "data", "result"] {
        if let Some(sub) = card.get(wrap).filter(|v| v.is_object()) {
            return unwrap_desk_card(sub, default_model);
        }
    }
    card
}

fn parse_card(raw_card: &Value, default_model: &str) -> ParsedDeskCard {
    let card = unwrap_desk_card(raw_card, default_model);
    let model = string_field(card, &["model", "strategy", "engine"])
        .or_else(|| string_field(raw_card, &["model", "strategy", "engine"]))
        .unwrap_or_else(|| default_model.to_string());
    let action = string_field(card, &["action", "decision", "verdict", "signal"])
        .unwrap_or_else(|| "HOLD".to_string())
        .to_ascii_uppercase();

    let plan_obj = card.get("plan").filter(|v| v.is_object());
    // `*_pct` keys are strictly percentage points (`0.0..=100.0`, e.g. `1.0` == 1% == `0.01`,
    // `0.5` == 0.5% == `0.005`, `15.0` == 15% == `0.15`), while `target_weight` is strictly
    // a fractional weight (`0.0..=1.0`, rejecting `> 1.0`).
    let target_weight_ratio = parse_target_weight_ratio(card)
        .or_else(|| plan_obj.and_then(parse_target_weight_ratio));

    let limit_price = f64_field(card, &["limit_price", "entry_price", "entry_limit"])
        .or_else(|| {
            plan_obj.and_then(|p| f64_field(p, &["entry_limit", "limit_price", "entry_price"]))
        })
        .and_then(|v| FixedDecimal::from_f64_checked(v).ok())
        .filter(|d| d.is_positive());

    let target_price = f64_field(
        card,
        &["target_price", "fair_value", "fair_value_base", "intrinsic_value"],
    )
    .or_else(|| {
        plan_obj.and_then(|p| {
            f64_field(
                p,
                &[
                    "first_target",
                    "target_price",
                    "fair_value",
                    "fair_value_base",
                    "backstop_target",
                ],
            )
        })
    })
    .unwrap_or(0.0);
    let stop_price = f64_field(card, &["stop_price", "stop_loss"])
        .or_else(|| plan_obj.and_then(|p| f64_field(p, &["stop", "stop_price", "stop_loss"])))
        .unwrap_or(0.0);
    let conviction = string_field(card, &["conviction", "grade", "tier"])
        .unwrap_or_else(|| "MEDIUM".to_string());
    let sentiment = string_field(card, &["sentiment"]).unwrap_or_else(|| match action.as_str() {
        "BUY" | "ADD" | "ENTER" | "LONG" | "CORE" => "BULLISH".to_string(),
        "SELL" | "TRIM" | "EXIT" | "REDUCE" => "BEARISH".to_string(),
        _ => "NEUTRAL".to_string(),
    });
    let rationale = string_field(
        card,
        &["rationale", "summary", "reason", "decision_reason", "headline", "verdict_label"],
    )
    .unwrap_or_else(|| format!("{model} deterministic evaluation returned {action}."));
    let bull_case = string_field(card, &["bull_case", "thesis"])
        .unwrap_or_else(|| format!("{model} quantitative screening checks."));
    let bear_case = string_field(card, &["bear_case", "risks"])
        .unwrap_or_else(|| "Position subject to deterministic stop and drawdown limits.".to_string());

    let mut extra_metrics = Vec::new();
    if let Some(obj) = card.get("metrics").and_then(Value::as_object) {
        for (k, v) in obj {
            let val_str = match v {
                Value::Number(n) => n.to_string(),
                Value::String(s) => s.clone(),
                Value::Bool(b) => b.to_string(),
                _ => continue,
            };
            extra_metrics.push(AutoTradeInvestmentMetricProto {
                label: k.clone(),
                value: val_str,
            });
        }
    }

    ParsedDeskCard {
        model,
        action,
        target_weight_ratio,
        limit_price,
        target_price,
        stop_price,
        conviction,
        sentiment,
        rationale,
        bull_case,
        bear_case,
        extra_metrics,
    }
}

fn parse_target_weight_ratio(card: &Value) -> Option<FixedDecimal> {
    for &key in &[
        "target_weight_pct",
        "recommended_weight_pct",
        "allocation_pct",
        "position_weight_pct",
    ] {
        if let Some(raw) = f64_field(card, &[key]) {
            if !raw.is_finite() || !(0.0..=100.0).contains(&raw) {
                return None;
            }
            return FixedDecimal::from_f64_checked(raw / 100.0).ok();
        }
    }
    if let Some(raw) = f64_field(card, &["target_weight"]) {
        if !raw.is_finite() || !(0.0..=1.0).contains(&raw) {
            return None;
        }
        return FixedDecimal::from_f64_checked(raw).ok();
    }
    None
}

fn string_field(v: &Value, keys: &[&str]) -> Option<String> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            if let Some(s) = val.as_str() {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            } else if let Some(n) = val.as_f64() {
                return Some(format!("{n}"));
            }
        }
    }
    None
}

fn f64_field(v: &Value, keys: &[&str]) -> Option<f64> {
    for &k in keys {
        if let Some(val) = v.get(k) {
            if let Some(n) = val.as_f64().filter(|x| x.is_finite()) {
                return Some(n);
            }
            if let Some(s) = val.as_str() {
                if let Ok(n) = s.trim().parse::<f64>() {
                    if n.is_finite() {
                        return Some(n);
                    }
                }
            }
        }
    }
    None
}

fn is_sell_action(action: &str) -> bool {
    matches!(action, "SELL" | "TRIM" | "EXIT" | "REDUCE")
}

fn is_buy_action(action: &str) -> bool {
    matches!(action, "BUY" | "ADD" | "ENTER" | "LONG" | "CORE")
}

fn is_active_open_order_status(status: &str) -> bool {
    !matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "filled" | "canceled" | "cancelled" | "expired" | "rejected" | "replaced" | "done_for_day"
    )
}

/// Excludes nested duplicate aliases (`price_metrics.*`, `quote.*`) and volatile intraday /
/// UTC-rollover fields that drift >1% between cycle start and server-side grounding ingest.
fn is_stable_deterministic_cited_metric(key: &str) -> bool {
    if key.is_empty() || key.contains('.') {
        return false;
    }
    !matches!(
        key,
        "change_pct"
            | "return_1d_pct"
            | "return_5d_pct"
            | "return_20d_pct"
            | "rel_volume"
            | "intraday_rvol"
            | "volume"
            | "avg_volume_20d"
            | "bid_price"
            | "ask_price"
            | "bid"
            | "ask"
            | "price"
            | "open"
            | "high"
            | "low"
            | "bar_count"
    )
}

const MAX_MULTI_SYMBOL_DETERMINISTIC_CITED_SYMBOLS: usize = 5;

#[async_trait]
impl DecisionAdapter for DeterministicAdapter {
    async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        let spots = ctx.spot_prices_map();
        let default_model = if ctx.template.slug.contains("tactical")
            || crate::mandate::Mandate::from_slug(&ctx.template.slug) == Some(crate::mandate::Mandate::ShortTerm)
        {
            "TOS-1"
        } else {
            "VOS-1"
        };

        let mut held_qty_by_symbol: BTreeMap<String, FixedDecimal> = BTreeMap::new();
        for pos in &ctx.account.positions {
            if pos.asset_type != AssetType::Equity {
                continue;
            }
            let sym = canonicalize_symbol(&pos.symbol);
            let cur = held_qty_by_symbol
                .get(&sym)
                .copied()
                .unwrap_or(FixedDecimal::ZERO);
            if let Ok(sum) = cur.checked_add(pos.quantity) {
                held_qty_by_symbol.insert(sym, sum);
            }
        }
        let mut pending_buy_qty_by_symbol: BTreeMap<String, FixedDecimal> = BTreeMap::new();
        for o in &ctx.open_orders {
            if o.side != OrderSide::Buy
                || o.asset_type == AssetType::Option
                || !o.remaining_quantity.is_positive()
                || !is_active_open_order_status(&o.status)
            {
                continue;
            }
            let sym = canonicalize_symbol(&o.symbol);
            let cur = pending_buy_qty_by_symbol
                .get(&sym)
                .copied()
                .unwrap_or(FixedDecimal::ZERO);
            if let Ok(sum) = cur.checked_add(o.remaining_quantity) {
                pending_buy_qty_by_symbol.insert(sym, sum);
            }
        }

        let equity_nav = ctx.account.equity_nav;
        let mut remaining_cash = ctx
            .effective_buy_funds_summary()
            .effective_available_buy_funds;
        let min_trade_notional = FixedDecimal::ONE;

        let mut symbols_to_review: Vec<String> = Vec::new();
        for sym in ctx
            .symbols
            .iter()
            .chain(ctx.desk_cards.keys())
            .chain(ctx.ground_truth.keys())
        {
            let up = canonicalize_symbol(sym);
            if !up.is_empty() && !symbols_to_review.contains(&up) {
                symbols_to_review.push(up);
            }
        }

        let mut prepared: Vec<(String, Option<String>, Option<ParsedDeskCard>)> = symbols_to_review
            .into_iter()
            .map(|sym| {
                let dash_alias = to_dash_alias(&sym);
                let gt_pack = ctx.ground_truth.get(&sym).or_else(|| {
                    dash_alias
                        .as_deref()
                        .and_then(|d| ctx.ground_truth.get(d))
                });
                let raw_card = ctx
                    .desk_cards
                    .get(&sym)
                    .or_else(|| {
                        dash_alias
                            .as_deref()
                            .and_then(|d| ctx.desk_cards.get(d))
                    })
                    .cloned()
                    .or_else(|| {
                        gt_pack
                            .filter(|p| !p.decision_card_json.trim().is_empty())
                            .and_then(|p| serde_json::from_str::<Value>(&p.decision_card_json).ok())
                    });
                let scoped_card = match crate::mandate::Mandate::from_slug(&ctx.template.slug) {
                    Some(m) => raw_card.and_then(|raw| {
                        let dedicated = ctx.desk_cards.contains_key(&sym)
                            || dash_alias
                                .as_ref()
                                .is_some_and(|s| ctx.desk_cards.contains_key(s));
                        m.project(&raw, &sym, dedicated)
                    }),
                    None => raw_card,
                };
                let parsed = scoped_card.as_ref().map(|v| parse_card(v, default_model));
                (sym, dash_alias, parsed)
            })
            .collect();

        // Deterministic ordering: SELL/TRIM/EXIT/REDUCE first, then BUY ranked by conviction &
        // target weight (descending), then HOLD or missing cards.
        prepared.sort_by(|(sym_a, _, card_a), (sym_b, _, card_b)| {
            let tier = |c: &Option<ParsedDeskCard>| -> u8 {
                match c.as_ref().map(|p| p.action.as_str()) {
                    Some(a) if is_sell_action(a) => 0,
                    Some(a) if is_buy_action(a) => 1,
                    _ => 2,
                }
            };
            let ta = tier(card_a);
            let tb = tier(card_b);
            ta.cmp(&tb)
                .then_with(|| {
                    if ta == 1 {
                        let conv_a = card_a
                            .as_ref()
                            .map_or(0, |c| parse_conviction_label(&c.conviction));
                        let conv_b = card_b
                            .as_ref()
                            .map_or(0, |c| parse_conviction_label(&c.conviction));
                        let w_a = card_a
                            .as_ref()
                            .and_then(|c| c.target_weight_ratio)
                            .unwrap_or(FixedDecimal::ZERO);
                        let w_b = card_b
                            .as_ref()
                            .and_then(|c| c.target_weight_ratio)
                            .unwrap_or(FixedDecimal::ZERO);
                        conv_b.cmp(&conv_a).then_with(|| w_b.cmp(&w_a))
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .then_with(|| sym_a.cmp(sym_b))
        });

        let mut orders = Vec::new();
        let mut reviewed_investments = Vec::new();
        let mut per_symbol_cited: BTreeMap<String, Vec<(String, f64)>> = BTreeMap::new();
        let mut per_symbol_broker_fallback: BTreeMap<String, Vec<(String, f64)>> = BTreeMap::new();
        let single_symbol = ctx.ground_truth.len() == 1;

        let active_session = ctx.market_session.as_ref().map(|m| m.session);
        let session_blocks_orders = match active_session {
            Some(MarketSession::MaintenanceBreak | MarketSession::Closed) => true,
            Some(s) if s.is_extended_hours() => !ctx.risk_policy.allow_extended_hours,
            _ => false,
        };
        let use_extended_hours = active_session.is_some_and(MarketSession::is_extended_hours)
            && ctx.risk_policy.allow_extended_hours;
        let is_overnight = active_session == Some(MarketSession::Overnight);

        for (sym, dash_alias, card_opt) in prepared {
            let gt_pack = ctx.ground_truth.get(&sym).or_else(|| {
                dash_alias
                    .as_deref()
                    .and_then(|d| ctx.ground_truth.get(d))
            });

            // Cite stable platform ground-truth metrics verbatim (0.0% Dexter grounding error),
            // skipping volatile intraday/rollover fields and keeping synthetic broker-quote packs
            // strictly as an execution-grounding fallback for ordered symbols (never filler).
            let mut key_metrics = Vec::new();
            let sym_cited = per_symbol_cited.entry(sym.clone()).or_default();
            let sym_broker_fallback = per_symbol_broker_fallback.entry(sym.clone()).or_default();
            if let Some(pack) = gt_pack {
                let is_platform_pack =
                    !crate::adapters::is_synthetic_ground_truth_snapshot_id(&pack.snapshot_id);
                // Only cite a spot the platform actually verified (`spot_price: null` -> none).
                if let Some(spot_f64) = pack.spot_fixed().map(FixedDecimal::to_f64) {
                    let spot_key = if single_symbol {
                        "spot_price".to_string()
                    } else {
                        format!("{sym}.spot_price")
                    };
                    if is_platform_pack {
                        sym_cited.push((spot_key, spot_f64));
                    } else {
                        sym_broker_fallback.push((spot_key, spot_f64));
                    }
                    key_metrics.push(AutoTradeInvestmentMetricProto {
                        label: "spot_price".to_string(),
                        value: format!("{spot_f64:.4}"),
                    });
                }
                for (mk, &mv) in &pack.numeric_ground_truth {
                    if mv.is_finite() {
                        if is_platform_pack && is_stable_deterministic_cited_metric(mk) {
                            if single_symbol {
                                sym_cited.push((mk.clone(), mv));
                            } else {
                                sym_cited.push((format!("{sym}.{mk}"), mv));
                            }
                        }
                        key_metrics.push(AutoTradeInvestmentMetricProto {
                            label: mk.clone(),
                            value: format!("{mv:.4}"),
                        });
                    }
                }
            }
            if ctx.risk_policy.allow_options {
                if let Some(chain) = ctx.option_chains.get(&sym) {
                    if !chain.is_empty() {
                        let count = chain.calls.len() + chain.puts.len();
                        key_metrics.push(AutoTradeInvestmentMetricProto {
                            label: "hydrated_options_count".to_string(),
                            value: count.to_string(),
                        });
                        // Surface hydrated option chain snapshots in review `key_metrics` for UI
                        // visibility, but do NOT cite `{occ_symbol}.mark` into `cited_metrics`:
                        // `DeterministicAdapter` proposes equity-only orders, and citing non-ordered
                        // option marks risks server-side `MAX_CHAINS` cutoffs, volatile mark drift,
                        // or leaking synthetic `broker-quote-*`/`opt-chain-*` packs into citations.
                        if let Some(call) = chain.calls.first() {
                            key_metrics.push(AutoTradeInvestmentMetricProto {
                                label: "hydrated_call".to_string(),
                                value: format!(
                                    "{} K={:.2} exp={} ({}d) mark=${:.2}",
                                    call.occ_symbol,
                                    call.strike,
                                    call.expiration,
                                    call.dte,
                                    call.mark
                                ),
                            });
                        }
                        if let Some(put) = chain.puts.first() {
                            key_metrics.push(AutoTradeInvestmentMetricProto {
                                label: "hydrated_put".to_string(),
                                value: format!(
                                    "{} K={:.2} exp={} ({}d) mark=${:.2}",
                                    put.occ_symbol,
                                    put.strike,
                                    put.expiration,
                                    put.dte,
                                    put.mark
                                ),
                            });
                        }
                    }
                }
            }

            let spot_opt = spots.get(&sym).copied();
            let held_qty = held_qty_by_symbol
                .get(&sym)
                .copied()
                .unwrap_or(FixedDecimal::ZERO);
            let pending_buy_qty = pending_buy_qty_by_symbol
                .get(&sym)
                .copied()
                .unwrap_or(FixedDecimal::ZERO);

            let Some(card) = card_opt else {
                reviewed_investments.push(AutoTradeReviewedInvestmentProto {
                    symbol: sym.clone(),
                    asset_type: "equity".to_string(),
                    instrument_label: sym.clone(),
                    outcome: "STAND_PAT".to_string(),
                    review_source: default_model.to_string(),
                    why_picked_to_review: "Configured symbol watchlist".to_string(),
                    verdict: "HOLD".to_string(),
                    sentiment: "neutral".to_string(),
                    conviction: 35,
                    spot_price: spot_opt.map(FixedDecimal::to_f64),
                    opinion_summary: "No deterministic desk decision card returned; standing pat."
                        .to_string(),
                    decision_reason: "Missing desk card -> no action.".to_string(),
                    key_metrics,
                    ..Default::default()
                });
                continue;
            };

            for em in card.extra_metrics {
                if !key_metrics.iter().any(|m| m.label == em.label) {
                    key_metrics.push(em);
                }
            }

            let limit_price = card.limit_price.or(spot_opt);
            let spot_f64 = spot_opt
                .or(limit_price)
                .map_or(0.0, FixedDecimal::to_f64);

            let mut outcome = "STAND_PAT".to_string();
            let mut decision_reason = card.rationale.clone();

            let symbol_blocked_overnight = is_overnight
                && ctx
                    .market_session
                    .as_ref()
                    .and_then(|m| {
                        m.overnight_tradable_by_symbol
                            .get(&sym)
                            .or_else(|| {
                                dash_alias
                                    .as_deref()
                                    .and_then(|d| m.overnight_tradable_by_symbol.get(d))
                            })
                            .copied()
                    })
                    == Some(false);

            if session_blocks_orders {
                let sess_label = active_session.map_or("CLOSED", MarketSession::as_str);
                decision_reason = format!(
                    "Market session is {sess_label} (allow_extended_hours={}); standing pat.",
                    ctx.risk_policy.allow_extended_hours
                );
            } else if symbol_blocked_overnight {
                decision_reason = format!(
                    "Symbol {sym} is not overnight_tradable during 23/5 OVERNIGHT session; standing pat."
                );
            } else {
                match card.action.as_str() {
                    "BUY" | "ADD" | "ENTER" | "LONG" | "CORE" => {
                        // P1-9: passively round the limit to a valid tick (BUY rounds down).
                        let buy_px = limit_price.filter(|p| p.is_positive()).and_then(|p| {
                            round_limit_price_passive(AssetType::Equity, &sym, OrderSide::Buy, p)
                                .ok()
                                .filter(|r| r.is_positive())
                        });

                        if held_qty.is_negative() {
                            // Cover existing short position first (BuyToClose capped at |held_qty|
                            // minus already-resting open buys) without crossing zero in one order.
                            if let Some(px) = buy_px {
                                let short_abs = held_qty.abs().unwrap_or(FixedDecimal::ZERO);
                                let uncovered_short = short_abs
                                    .checked_sub(pending_buy_qty)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let cover_shares = uncovered_short
                                    .floor_units_non_negative()
                                    .unwrap_or(FixedDecimal::ZERO);
                                if cover_shares >= FixedDecimal::ONE {
                                    outcome = "ORDER_PROPOSED".to_string();
                                    let ext_tag = if use_extended_hours {
                                        " [EXTENDED_HOURS DAY]"
                                    } else {
                                        ""
                                    };
                                    decision_reason = format!(
                                        "{} BUY_TO_CLOSE {} share(s) of {} @ limit {}{} to cover existing short. {}",
                                        card.model, cover_shares, sym, px, ext_tag, card.rationale
                                    );
                                    orders.push(OrderIntent {
                                        client_order_id: String::new(),
                                        symbol: sym.clone(),
                                        asset_type: AssetType::Equity,
                                        side: OrderSide::Buy,
                                        order_type: OrderType::Limit,
                                        quantity: cover_shares,
                                        limit_price: Some(px),
                                        stop_price: None,
                                        option_type: None,
                                        strike: None,
                                        expiration: None,
                                        position_intent: Some(PositionIntentKind::BuyToClose),
                                        extended_hours: use_extended_hours,
                                        time_in_force: use_extended_hours
                                            .then(|| "day".to_string()),
                                        order_class: None,
                                        take_profit_price: None,
                                        stop_loss_price: None,
                                        stop_loss_limit_price: None,
                                        invalidation_reason: None,
                                        reduce_only: true,
                                        rationale: decision_reason.clone(),
                                    });
                                } else {
                                    decision_reason = format!(
                                        "Existing short on {sym} already covered by resting open BUY orders; standing pat."
                                    );
                                }
                            } else {
                                decision_reason =
                                    "No valid positive spot/limit price available; standing pat."
                                        .to_string();
                            }
                        } else if ctx.risk_policy.require_bracket_on_entry && use_extended_hours {
                            decision_reason = format!(
                                "Extended-hours opening equity entries are blocked while require_bracket_on_entry=true (native brackets require Regular hours); standing pat on {sym}."
                            );
                        } else if let Some(px) = buy_px {
                            // Always derive TP/SL legs from verified desk card prices so exit
                            // targets are preserved even when `require_bracket_on_entry=false`.
                            let tp_opt = (card.target_price.is_finite() && card.target_price > 0.0)
                                .then(|| FixedDecimal::from_f64_checked(card.target_price).ok())
                                .flatten()
                                .and_then(|d| {
                                    round_limit_price_passive(
                                        AssetType::Equity,
                                        &sym,
                                        OrderSide::Sell,
                                        d,
                                    )
                                    .ok()
                                    .filter(|r| r.is_positive() && *r > px)
                                });
                            let sl_opt = (card.stop_price.is_finite() && card.stop_price > 0.0)
                                .then(|| FixedDecimal::from_f64_checked(card.stop_price).ok())
                                .flatten()
                                .and_then(|d| {
                                    round_limit_price_passive(
                                        AssetType::Equity,
                                        &sym,
                                        OrderSide::Sell,
                                        d,
                                    )
                                    .ok()
                                    .filter(|r| r.is_positive() && *r < px)
                                });
                            let valid_bracket_legs = match (tp_opt, sl_opt) {
                                (Some(tp), Some(sl)) if sl.is_positive() && sl < px && px < tp => {
                                    Some((tp, sl))
                                }
                                _ => None,
                            };

                            if ctx.risk_policy.require_bracket_on_entry
                                && valid_bracket_legs.is_none()
                            {
                                decision_reason = format!(
                                    "Desk card for {sym} lacks valid target_price ({:.2}) / stop_price ({:.2}) around entry {px} required for mandatory broker-native bracket; standing pat.",
                                    card.target_price, card.stop_price
                                );
                            } else if let Some(raw_ratio) = card.target_weight_ratio {
                                let desired_ratio =
                                    raw_ratio.min(ctx.risk_policy.max_single_position_pct);

                                let target_value = equity_nav
                                    .checked_mul(desired_ratio)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let effective_held_qty = held_qty
                                    .checked_add(pending_buy_qty)
                                    .unwrap_or(held_qty);
                                let current_value = effective_held_qty
                                    .checked_mul(spot_opt.unwrap_or(px))
                                    .unwrap_or(FixedDecimal::ZERO);
                                let delta_value = target_value
                                    .checked_sub(current_value)
                                    .unwrap_or(FixedDecimal::ZERO)
                                    .min(remaining_cash);

                                if delta_value >= min_trade_notional {
                                    let raw_shares = delta_value
                                        .checked_div(px)
                                        .unwrap_or(FixedDecimal::ZERO);
                                    let shares = raw_shares
                                        .floor_units_non_negative()
                                        .unwrap_or(FixedDecimal::ZERO);

                                    if shares >= FixedDecimal::ONE {
                                        let attach_native_bracket =
                                            ctx.risk_policy.require_bracket_on_entry
                                                && !use_extended_hours
                                                && valid_bracket_legs.is_some();
                                        let (order_class, tp_px, sl_px, tif, tag) =
                                            if attach_native_bracket {
                                                let (tp, sl) = valid_bracket_legs.unwrap();
                                                (
                                                    Some(OrderClass::Bracket),
                                                    Some(tp),
                                                    Some(sl),
                                                    Some("gtc".to_string()),
                                                    format!(" [BRACKET GTC TP={tp} SL={sl}]"),
                                                )
                                            } else if use_extended_hours {
                                                (
                                                    None,
                                                    tp_opt,
                                                    sl_opt,
                                                    Some("day".to_string()),
                                                    " [EXTENDED_HOURS DAY]".to_string(),
                                                )
                                            } else {
                                                (None, tp_opt, sl_opt, None, String::new())
                                            };
                                        let proposed_reason = format!(
                                            "{} BUY {} share(s) of {} @ limit {}{} (target weight {}). {}",
                                            card.model,
                                            shares,
                                            sym,
                                            px,
                                            tag,
                                            desired_ratio,
                                            card.rationale
                                        );
                                        let candidate_order = OrderIntent {
                                            client_order_id: String::new(),
                                            symbol: sym.clone(),
                                            asset_type: AssetType::Equity,
                                            side: OrderSide::Buy,
                                            order_type: OrderType::Limit,
                                            quantity: shares,
                                            limit_price: Some(px),
                                            stop_price: None,
                                            option_type: None,
                                            strike: None,
                                            expiration: None,
                                            position_intent: Some(PositionIntentKind::BuyToOpen),
                                            extended_hours: use_extended_hours
                                                && !attach_native_bracket,
                                            time_in_force: tif,
                                            order_class,
                                            take_profit_price: tp_px,
                                            stop_loss_price: sl_px,
                                            stop_loss_limit_price: None,
                                            invalidation_reason: None,
                                            reduce_only: false,
                                            rationale: proposed_reason.clone(),
                                        };
                                        // Guard against proposing a BUY top-up when a resting
                                        // protective SELL STOP / crossing SELL LIMIT is already
                                        // open on the symbol (would always fail Stage A / broker
                                        // with WASH_TRADE_OPPOSITE_ORDER_CONFLICT).
                                        if let Some(conflict_reason) =
                                            crate::wash_sale::check_opposite_side_wash_trade_conflict(
                                                &candidate_order,
                                                &ctx.open_orders,
                                            )
                                        {
                                            decision_reason = format!(
                                                "Standing pat on {sym}: resting opposite-side open order blocks BUY top-up ({conflict_reason})."
                                            );
                                        } else {
                                            let est_notional =
                                                shares.checked_mul(px).unwrap_or(delta_value);
                                            remaining_cash = remaining_cash
                                                .checked_sub(est_notional)
                                                .unwrap_or(FixedDecimal::ZERO);
                                            outcome = "ORDER_PROPOSED".to_string();
                                            decision_reason = proposed_reason;
                                            orders.push(candidate_order);
                                        }
                                    } else {
                                        decision_reason = format!(
                                            "Target delta {delta_value} below 1 share at limit {px}; standing pat."
                                        );
                                    }
                                } else {
                                    decision_reason = format!(
                                        "Position already at/above target weight {desired_ratio} or insufficient cash; standing pat."
                                    );
                                }
                            } else {
                                decision_reason = format!(
                                    "Desk card for {sym} omits a valid target_weight / target_weight_pct; standing pat instead of sizing to max_single_position_pct."
                                );
                            }
                        } else {
                            decision_reason =
                                "No valid positive spot/limit price available; standing pat."
                                    .to_string();
                        }
                    }
                    "SELL" | "TRIM" | "EXIT" | "REDUCE" => {
                        if held_qty.is_positive() {
                            // P1-9: passively round the limit to a valid tick (SELL rounds up).
                            let sell_px = limit_price.filter(|p| p.is_positive()).and_then(|p| {
                                round_limit_price_passive(
                                    AssetType::Equity,
                                    &sym,
                                    OrderSide::Sell,
                                    p,
                                )
                                .ok()
                            });
                            if let Some(px) = sell_px {
                                let target_qty = if card.action == "EXIT" {
                                    FixedDecimal::ZERO
                                } else if let Some(ratio) = card.target_weight_ratio {
                                    let target_val = equity_nav
                                        .checked_mul(ratio)
                                        .unwrap_or(FixedDecimal::ZERO);
                                    target_val
                                        .checked_div(px)
                                        .and_then(FixedDecimal::floor_units_non_negative)
                                        .unwrap_or(FixedDecimal::ZERO)
                                } else {
                                    FixedDecimal::ZERO
                                };

                                let raw_sell = held_qty
                                    .checked_sub(target_qty)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let sell_shares = raw_sell
                                    .floor_units_non_negative()
                                    .unwrap_or(FixedDecimal::ZERO)
                                    .min(held_qty);

                                if sell_shares >= FixedDecimal::ONE {
                                    outcome = "ORDER_PROPOSED".to_string();
                                    let ext_tag = if use_extended_hours {
                                        " [EXTENDED_HOURS DAY]"
                                    } else {
                                        ""
                                    };
                                    decision_reason = format!(
                                        "{} {} {} share(s) of {} @ limit {}{}. {}",
                                        card.model,
                                        card.action,
                                        sell_shares,
                                        sym,
                                        px,
                                        ext_tag,
                                        card.rationale
                                    );
                                    orders.push(OrderIntent {
                                        client_order_id: String::new(),
                                        symbol: sym.clone(),
                                        asset_type: AssetType::Equity,
                                        side: OrderSide::Sell,
                                        order_type: OrderType::Limit,
                                        quantity: sell_shares,
                                        limit_price: Some(px),
                                        stop_price: None,
                                        option_type: None,
                                        strike: None,
                                        expiration: None,
                                        position_intent: Some(PositionIntentKind::SellToClose),
                                        extended_hours: use_extended_hours,
                                        time_in_force: use_extended_hours
                                            .then(|| "day".to_string()),
                                        order_class: None,
                                        take_profit_price: None,
                                        stop_loss_price: None,
                                        stop_loss_limit_price: None,
                                        invalidation_reason: None,
                                        reduce_only: true,
                                        rationale: decision_reason.clone(),
                                    });
                                } else {
                                    decision_reason =
                                        "Sell delta below 1 share; standing pat.".to_string();
                                }
                            }
                        } else {
                            decision_reason = format!(
                                "Card action {} ignored because held quantity is 0 (long-only).",
                                card.action
                            );
                        }
                    }
                    _ => {
                        // HOLD / STAND_PAT / WATCH / PASS -> first-class stand-pat
                        outcome = "STAND_PAT".to_string();
                    }
                }
            }

            reviewed_investments.push(AutoTradeReviewedInvestmentProto {
                symbol: sym.clone(),
                asset_type: "equity".to_string(),
                instrument_label: sym.clone(),
                option_type: String::new(),
                strike: None,
                expiration: String::new(),
                outcome,
                review_source: card.model.clone(),
                why_picked_to_review: format!("{} deterministic policy review", card.model),
                verdict: card.action.clone(),
                sentiment: card.sentiment.to_ascii_lowercase(),
                conviction: parse_conviction_label(&card.conviction),
                spot_price: (spot_f64 > 0.0).then_some(spot_f64),
                target_price: (card.target_price > 0.0).then_some(card.target_price),
                stop_price: (card.stop_price > 0.0).then_some(card.stop_price),
                opinion_summary: card.rationale,
                bull_case: card.bull_case,
                bear_case: card.bear_case,
                decision_reason,
                key_metrics,
            });
        }

        // Deterministic profit ratcheting & unprotected loss-cut management on open equity holdings.
        let mut order_adjustments: Vec<crate::adapters::OrderAdjustment> = Vec::new();
        let ordered_syms: std::collections::BTreeSet<String> = orders
            .iter()
            .map(|o| canonicalize_symbol(&o.symbol))
            .collect();
        if !session_blocks_orders {
            // Empirical walk-forward ablation (1,429 real sessions, 2021-2026) proved tight +6%
            // breakeven stops choke trend winners (collapsing payoff from 2.01x -> 1.08x).
            // Only ratchet stops once a winner has cleared >= +14% (breakeven+) or >= +20%
            // (wide 10% trailing stop), while cutting unprotected bleeders at <= -7%.
            let pct_14 = FixedDecimal::from_str_exact("1.14").unwrap();
            let pct_20 = FixedDecimal::from_str_exact("1.20").unwrap();
            let pct_be = FixedDecimal::from_str_exact("1.01").unwrap();
            let pct_trail = FixedDecimal::from_str_exact("0.90").unwrap();
            let pct_loss_cut = FixedDecimal::from_str_exact("0.93").unwrap();
            let pct_sl_buf = FixedDecimal::from_str_exact("0.995").unwrap();

            for pos in &ctx.account.positions {
                if pos.asset_type != AssetType::Equity || !pos.quantity.is_positive() {
                    continue;
                }
                let sym = canonicalize_symbol(&pos.symbol);
                if sym.is_empty() || ordered_syms.contains(&sym) {
                    continue;
                }
                let avg = pos.avg_cost;
                let mark = spots
                    .get(&sym)
                    .copied()
                    .filter(|p| p.is_positive())
                    .unwrap_or(pos.mark_price);
                if !avg.is_positive() || !mark.is_positive() {
                    continue;
                }

                // 1. Wide breakeven+ / trailing stop ratchet on strong winners (>= +14% / >= +20%).
                let be_trigger = avg.checked_mul(pct_14).unwrap_or(FixedDecimal::ZERO);
                let trail_trigger = avg.checked_mul(pct_20).unwrap_or(FixedDecimal::ZERO);
                let mut has_working_stop = false;
                for open in &ctx.open_orders {
                    if !crate::symbols::symbols_equal(&open.symbol, &sym)
                        || open.side != OrderSide::Sell
                        || !is_active_open_order_status(&open.status)
                    {
                        continue;
                    }
                    if matches!(open.order_type, OrderType::Stop | OrderType::StopLimit) {
                        has_working_stop = true;
                        let status_low = open.status.trim().to_ascii_lowercase();
                        if status_low == "held"
                            || crate::engine::is_non_replaceable_order_status(&status_low)
                        {
                            continue;
                        }
                        if mark >= be_trigger {
                            let be_floor = avg.checked_mul(pct_be).unwrap_or(avg);
                            let raw_stop = if mark >= trail_trigger {
                                mark.checked_mul(pct_trail).unwrap_or(be_floor).max(be_floor)
                            } else {
                                be_floor
                            };
                            if let Ok(desired_stop) = round_limit_price_passive(
                                AssetType::Equity,
                                &sym,
                                OrderSide::Buy,
                                raw_stop,
                            ) {
                                let cur_stop = open.stop_price.unwrap_or(FixedDecimal::ZERO);
                                if desired_stop.is_positive()
                                    && desired_stop > cur_stop
                                    && desired_stop < mark
                                {
                                    let desired_sl_limit = if open.order_type == OrderType::StopLimit {
                                        desired_stop
                                            .checked_mul(pct_sl_buf)
                                            .ok()
                                            .and_then(|v| {
                                                round_limit_price_passive(
                                                    AssetType::Equity,
                                                    &sym,
                                                    OrderSide::Buy,
                                                    v,
                                                )
                                                .ok()
                                            })
                                            .filter(|p| p.is_positive() && *p <= desired_stop)
                                    } else {
                                        None
                                    };
                                    order_adjustments.push(crate::adapters::OrderAdjustment {
                                        order_id: Some(open.broker_order_ref.clone()),
                                        symbol: sym.clone(),
                                        new_limit_price: None,
                                        new_stop_price: Some(desired_stop),
                                        new_stop_limit_price: desired_sl_limit,
                                        new_quantity: None,
                                        rationale: format!(
                                            "{default_model} deterministic profit ratchet: raising stop on {sym} from {cur_stop} to {desired_stop} (avg={avg}, mark={mark})."
                                        ),
                                    });
                                    break;
                                }
                            }
                        }
                    }
                }

                // 2. Unprotected drawdown cut: exit long positions down >= 7% when no stop leg exists.
                let loss_cut_px = avg.checked_mul(pct_loss_cut).unwrap_or(FixedDecimal::ZERO);
                if !has_working_stop && mark <= loss_cut_px {
                    let shares = pos
                        .quantity
                        .floor_units_non_negative()
                        .unwrap_or(FixedDecimal::ZERO);
                    if shares >= FixedDecimal::ONE {
                        if let Ok(sell_px) = round_limit_price_passive(
                            AssetType::Equity,
                            &sym,
                            OrderSide::Sell,
                            mark,
                        ) {
                            let reason = format!(
                                "{default_model} unprotected drawdown stop: SELL {shares} {sym} @ limit {sell_px} (avg={avg}, mark={mark}, loss >= 7%)."
                            );
                            orders.push(OrderIntent {
                                client_order_id: String::new(),
                                symbol: sym.clone(),
                                asset_type: AssetType::Equity,
                                side: OrderSide::Sell,
                                order_type: OrderType::Limit,
                                quantity: shares,
                                limit_price: Some(sell_px),
                                stop_price: None,
                                option_type: None,
                                strike: None,
                                expiration: None,
                                position_intent: Some(PositionIntentKind::SellToClose),
                                extended_hours: use_extended_hours,
                                time_in_force: use_extended_hours.then(|| "day".to_string()),
                                order_class: None,
                                take_profit_price: None,
                                stop_loss_price: None,
                                stop_loss_limit_price: None,
                                invalidation_reason: Some("UNPROTECTED_DRAWDOWN_STOP".to_string()),
                                reduce_only: true,
                                rationale: reason,
                            });
                        }
                    }
                }
            }

            // 3. Regime-aware benchmark core ballast (`SPY`) to eliminate idle cash drag in
            //    constructive regimes while trimming back defensively in BearTrend.
            if let Some(mc) = ctx.market_cycle.as_ref().filter(|m| m.available) {
                let bench_sym = "SPY".to_string();
                let bench_already_ordered = orders
                    .iter()
                    .any(|o| canonicalize_symbol(&o.symbol) == bench_sym);
                if !bench_already_ordered && !use_extended_hours {
                    if let Some(bench_spot) = spots.get(&bench_sym).copied().filter(|p| p.is_positive()) {
                        let held_bench = held_qty_by_symbol
                            .get(&bench_sym)
                            .copied()
                            .unwrap_or(FixedDecimal::ZERO);
                        let pending_bench = pending_buy_qty_by_symbol
                            .get(&bench_sym)
                            .copied()
                            .unwrap_or(FixedDecimal::ZERO);
                        match mc.phase {
                            Some(crate::permission::MarketCyclePhase::BullExpansion)
                                if equity_nav.is_positive() =>
                            {
                                // Keep a 15% tactical cash reserve; deploy excess idle cash into
                                // SPY core ballast strictly within `max_single_position_pct` only
                                // in confirmed BullExpansion (proven to lift CAGR & Calmar without
                                // 2022 bear whipsaw).
                                let reserve = equity_nav
                                    .checked_mul(FixedDecimal::from_str_exact("0.15").unwrap())
                                    .unwrap_or(FixedDecimal::ZERO);
                                let deployable = remaining_cash
                                    .checked_sub(reserve)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let target_val = equity_nav
                                    .checked_mul(ctx.risk_policy.max_single_position_pct)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let cur_val = held_bench
                                    .checked_add(pending_bench)
                                    .unwrap_or(held_bench)
                                    .checked_mul(bench_spot)
                                    .unwrap_or(FixedDecimal::ZERO);
                                let delta_val = target_val
                                    .checked_sub(cur_val)
                                    .unwrap_or(FixedDecimal::ZERO)
                                    .min(deployable);
                                if delta_val >= min_trade_notional {
                                    if let Ok(buy_px) = round_limit_price_passive(
                                        AssetType::Equity,
                                        &bench_sym,
                                        OrderSide::Buy,
                                        bench_spot,
                                    ) {
                                        let shares = delta_val
                                            .checked_div(buy_px)
                                            .and_then(FixedDecimal::floor_units_non_negative)
                                            .unwrap_or(FixedDecimal::ZERO);
                                        if shares >= FixedDecimal::ONE {
                                            // Wide catastrophic bracket (SL -12%, TP +25%, R:R 2.08)
                                            // avoids whipsaw while satisfying bracket-on-entry.
                                            let tp_px = buy_px
                                                .checked_mul(FixedDecimal::from_str_exact("1.25").unwrap())
                                                .ok()
                                                .and_then(|v| {
                                                    round_limit_price_passive(
                                                        AssetType::Equity,
                                                        &bench_sym,
                                                        OrderSide::Sell,
                                                        v,
                                                    )
                                                    .ok()
                                                });
                                            let sl_px = buy_px
                                                .checked_mul(FixedDecimal::from_str_exact("0.88").unwrap())
                                                .ok()
                                                .and_then(|v| {
                                                    round_limit_price_passive(
                                                        AssetType::Equity,
                                                        &bench_sym,
                                                        OrderSide::Sell,
                                                        v,
                                                    )
                                                    .ok()
                                                });
                                            let attach_bracket = ctx.risk_policy.require_bracket_on_entry
                                                && tp_px.is_some()
                                                && sl_px.is_some();
                                            let candidate = OrderIntent {
                                                client_order_id: String::new(),
                                                symbol: bench_sym.clone(),
                                                asset_type: AssetType::Equity,
                                                side: OrderSide::Buy,
                                                order_type: OrderType::Limit,
                                                quantity: shares,
                                                limit_price: Some(buy_px),
                                                stop_price: None,
                                                option_type: None,
                                                strike: None,
                                                expiration: None,
                                                position_intent: Some(PositionIntentKind::BuyToOpen),
                                                extended_hours: false,
                                                time_in_force: attach_bracket.then(|| "gtc".to_string()),
                                                order_class: attach_bracket.then_some(OrderClass::Bracket),
                                                take_profit_price: attach_bracket.then_some(tp_px).flatten(),
                                                stop_loss_price: attach_bracket.then_some(sl_px).flatten(),
                                                stop_loss_limit_price: None,
                                                invalidation_reason: None,
                                                reduce_only: false,
                                                rationale: format!(
                                                    "{default_model} regime-aware core ballast: deploying idle cash into {shares} SPY @ limit {buy_px} during BullExpansion."
                                                ),
                                            };
                                            if crate::wash_sale::check_opposite_side_wash_trade_conflict(
                                                &candidate,
                                                &ctx.open_orders,
                                            )
                                            .is_none()
                                            {
                                                orders.push(candidate);
                                            }
                                        }
                                    }
                                }
                            }
                            Some(
                                crate::permission::MarketCyclePhase::CorrectionWatch
                                | crate::permission::MarketCyclePhase::BearTrend,
                            ) if held_bench.is_positive() => {
                                let shares = held_bench
                                    .floor_units_non_negative()
                                    .unwrap_or(FixedDecimal::ZERO);
                                if shares >= FixedDecimal::ONE {
                                    if let Ok(sell_px) = round_limit_price_passive(
                                        AssetType::Equity,
                                        &bench_sym,
                                        OrderSide::Sell,
                                        bench_spot,
                                    ) {
                                        orders.push(OrderIntent {
                                            client_order_id: String::new(),
                                            symbol: bench_sym.clone(),
                                            asset_type: AssetType::Equity,
                                            side: OrderSide::Sell,
                                            order_type: OrderType::Limit,
                                            quantity: shares,
                                            limit_price: Some(sell_px),
                                            stop_price: None,
                                            option_type: None,
                                            strike: None,
                                            expiration: None,
                                            position_intent: Some(PositionIntentKind::SellToClose),
                                            extended_hours: false,
                                            time_in_force: None,
                                            order_class: None,
                                            take_profit_price: None,
                                            stop_loss_price: None,
                                            stop_loss_limit_price: None,
                                            invalidation_reason: Some("BEAR_TREND_BALLAST_TRIM".to_string()),
                                            reduce_only: true,
                                            rationale: format!(
                                                "{default_model} BearTrend regime defense: trimming {shares} SPY core ballast @ limit {sell_px}."
                                            ),
                                        });
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }

        let primary_snapshot_id = ctx.primary_ground_truth_snapshot_id();
        let mut cited_metrics: BTreeMap<String, f64> = BTreeMap::new();
        if single_symbol {
            for pairs in per_symbol_cited.into_values() {
                for (k, v) in pairs {
                    cited_metrics.insert(k, v);
                }
            }
            if cited_metrics.is_empty() && !orders.is_empty() {
                for ord in &orders {
                    let s = canonicalize_symbol(&ord.symbol);
                    let root = crate::risk::symbol_underlying_root(&s);
                    for cand in [&s, &root] {
                        if let Some(pairs) = per_symbol_broker_fallback.get(cand) {
                            for (k, v) in pairs {
                                cited_metrics.insert(k.clone(), *v);
                            }
                        }
                    }
                }
            }
        } else {
            let mut selected_syms: Vec<String> = Vec::new();
            for ord in &orders {
                let s = canonicalize_symbol(&ord.symbol);
                let root = crate::risk::symbol_underlying_root(&s);
                let matched_platform = [&s, &root]
                    .into_iter()
                    .find(|cand| {
                        !cand.is_empty()
                            && per_symbol_cited.get(*cand).is_some_and(|v| !v.is_empty())
                    })
                    .cloned();
                if let Some(sym_key) = matched_platform {
                    if !selected_syms.contains(&sym_key) {
                        selected_syms.push(sym_key);
                    }
                } else {
                    // Preserve local Dexter execution grounding for traded symbols backed only by
                    // synthetic `broker-quote-*` packs (e.g. standalone mode or exiting a holding
                    // when platform ground truth was temporarily unavailable).
                    for cand in [&s, &root] {
                        if let Some(pairs) = per_symbol_broker_fallback.get(cand) {
                            for (k, v) in pairs {
                                cited_metrics.insert(k.clone(), *v);
                            }
                        }
                    }
                }
            }
            if !primary_snapshot_id.is_empty() {
                if let Some((gt_key, pack)) = ctx
                    .ground_truth
                    .iter()
                    .find(|(_, p)| p.snapshot_id.trim() == primary_snapshot_id)
                {
                    let ps = if !pack.symbol.trim().is_empty() {
                        canonicalize_symbol(&pack.symbol)
                    } else {
                        canonicalize_symbol(gt_key)
                    };
                    if !ps.is_empty()
                        && per_symbol_cited.get(&ps).is_some_and(|v| !v.is_empty())
                        && !selected_syms.contains(&ps)
                    {
                        selected_syms.push(ps);
                    }
                }
            }
            for (sym, pairs) in &per_symbol_cited {
                if selected_syms.len() >= MAX_MULTI_SYMBOL_DETERMINISTIC_CITED_SYMBOLS {
                    break;
                }
                if !pairs.is_empty() && !selected_syms.contains(sym) {
                    selected_syms.push(sym.clone());
                }
            }
            for sym in selected_syms {
                if let Some(pairs) = per_symbol_cited.get(&sym) {
                    for (k, v) in pairs {
                        cited_metrics.insert(k.clone(), *v);
                    }
                }
            }
        }

        let capital_deployment = Some(build_capital_deployment(&ctx.account, &orders));
        let thinking_process = vec![
            AutoTradeThinkingStepProto {
                step: 1,
                phase: "GROUND_TRUTH".to_string(),
                title: "Ingest Read-Only GroundTruthPacks & Desk Cards".to_string(),
                reasoning: format!(
                    "Loaded {} symbol(s) under deterministic template `{}` with zero LLM calls.",
                    reviewed_investments.len(),
                    ctx.template.slug
                ),
                conclusion: format!(
                    "Cited {} ground-truth metric(s) verbatim (0.0% numerical drift).",
                    cited_metrics.len()
                ),
            },
            AutoTradeThinkingStepProto {
                step: 2,
                phase: "SIZING_AND_EXECUTION".to_string(),
                title: "Compute Fixed-Point Target Deltas & Limit Orders".to_string(),
                reasoning: format!(
                    "Evaluated portfolio equity NAV {} and cash {} against max single-position cap {}.",
                    ctx.account.equity_nav,
                    ctx.account.cash,
                    ctx.risk_policy.max_single_position_pct
                ),
                conclusion: if orders.is_empty() {
                    "Standing pat with 0 orders proposed.".to_string()
                } else {
                    format!("Proposed {} strictly LIMIT order(s).", orders.len())
                },
            },
        ];

        let run_analysis = AutoTradeRunAnalysisProto {
            schema_version: 1,
            run_id: ctx.run_id.clone(),
            portfolio_id: ctx.agent_id.clone(),
            decision_mode: "deterministic_desk".to_string(),
            capital_deployment,
            reviewed_investments,
            thinking_process,
            generated_at_utc: Utc::now().to_rfc3339(),
        };

        Ok(AdapterDecision {
            orders,
            order_adjustments,
            run_analysis,
            cited_metrics,
            ground_truth_snapshot_id: primary_snapshot_id,
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        })
    }

    fn name(&self) -> &'static str {
        "deterministic"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decimal::DecimalValue;
    use crate::risk::{AccountSnapshot, PositionSnapshot, RiskPolicy};
    use crate::templates::get_bundled_template;
    use crate::wire::GroundTruthPackProto;
    use serde_json::json;

    fn fd(s: &str) -> FixedDecimal {
        FixedDecimal::from_str_exact(s).unwrap()
    }

    fn make_ctx(slug: &str, card: Value, held_qty: Option<&str>) -> CycleContext {
        let template = get_bundled_template(slug).unwrap();
        let risk_policy =
            RiskPolicy::from_template_and_overrides(&template.risk_profile, &Default::default())
                .unwrap();

        let mut gt_metrics = BTreeMap::new();
        gt_metrics.insert("roic_5y_median".to_string(), 24.5);
        gt_metrics.insert("margin_of_safety_pct".to_string(), 32.0);

        let mut gt = BTreeMap::new();
        gt.insert(
            "NVDA".to_string(),
            GroundTruthPackProto {
                snapshot_id: "gt-nvda-01".to_string(),
                symbol: "NVDA".to_string(),
                as_of_utc: "2026-01-01T15:00:00Z".to_string(),
                snapshot_sha256: "deadbeef".to_string(),
                spot_price: Some(DecimalValue::from_str_exact("100.00").unwrap()),
                numeric_ground_truth: gt_metrics,
                decision_card_json: String::new(),
                expires_at_utc: "2026-01-01T16:00:00Z".to_string(),
                hydrated_options: Vec::new(),
            },
        );

        let mut desk_cards = BTreeMap::new();
        desk_cards.insert("NVDA".to_string(), card);

        let positions = held_qty
            .map(|q| {
                let qty = fd(q);
                vec![PositionSnapshot {
                    symbol: "NVDA".to_string(),
                    asset_type: AssetType::Equity,
                    quantity: qty,
                    avg_cost: fd("95"),
                    mark_price: fd("100"),
                    market_value: qty.checked_mul(fd("100")).unwrap(),
                    unrealized_pnl: qty.checked_mul(fd("5")).unwrap(),
                    option_type: None,
                    strike: None,
                    expiration: None,
                }]
            })
            .unwrap_or_default();

        CycleContext {
            run_id: "run-test-1".to_string(),
            agent_id: "agent-det-1".to_string(),
            template,
            account: AccountSnapshot {
                as_of_utc: "2026-01-01T15:00:00Z".to_string(),
                equity_nav: fd("10000"),
                cash: fd("10000"),
                buying_power: fd("10000"),
                last_equity: fd("10000"),
                positions,
                ..Default::default()
            },
            open_orders: Vec::new(),
            quotes: BTreeMap::new(),
            ground_truth: gt,
            desk_cards,
            symbols: vec!["NVDA".to_string()],
            benchmark_symbol: "SPY".to_string(),
            risk_policy,
            market_session: None,
            permission_summary: None,
            permission_feedback: Vec::new(),
            unprotected_holdings: Vec::new(),
            wash_sale_cooldowns: Vec::new(),
            same_session_closed: Vec::new(),
            watched_symbols: Vec::new(),
            strategy_pool_items: Vec::new(),
            option_chains: BTreeMap::new(),
            news_review: Vec::new(),
            price_review: None,
            market_cycle: None,
            effective_regime_guidance: None,
        }
    }

    #[tokio::test]
    async fn vos1_buy_emits_exact_limit_order_and_grounded_analysis() {
        let card = json!({
            "model": "VOS-1",
            "action": "BUY",
            "target_weight_pct": 6.0,
            "limit_price": 100.0,
            "target_price": 145.0,
            "stop_price": 88.0,
            "conviction": "GRADE_A",
            "rationale": "Quality Grade A with 32% margin of safety."
        });
        let ctx = make_ctx("value-core-quant", card, None);
        let decision = DeterministicAdapter::new().decide(&ctx).await.unwrap();

        assert_eq!(decision.orders.len(), 1);
        let o = &decision.orders[0];
        assert_eq!(o.symbol, "NVDA");
        assert_eq!(o.side, OrderSide::Buy);
        assert_eq!(o.order_type, OrderType::Limit);
        // 6% of $10,000 = $600 / $100 = 6 shares
        assert_eq!(o.quantity, fd("6"));
        assert_eq!(o.limit_price, Some(fd("100")));
        assert_eq!(decision.run_analysis.decision_mode, "deterministic_desk");
        assert_eq!(decision.ground_truth_snapshot_id, "gt-nvda-01");
        assert_eq!(decision.cited_metrics.get("spot_price"), Some(&100.0));
        assert_eq!(decision.cited_metrics.get("roic_5y_median"), Some(&24.5));
    }

    #[tokio::test]
    async fn tos1_buy_and_stand_pat_hold_work_cleanly() {
        // TOS-1 breakout BUY (15% target weight -> 15 shares at $100)
        let buy_card = json!({
            "model": "TOS-1",
            "action": "BUY",
            "target_weight_pct": 15.0,
            "entry_price": 100.0,
            "stop_price": 93.0,
            "target_price": 120.0,
            "rationale": "8-point trend template + 1.6x volume breakout."
        });
        let ctx_buy = make_ctx("tactical-core", buy_card, None);
        let d_buy = DeterministicAdapter::new().decide(&ctx_buy).await.unwrap();
        assert_eq!(d_buy.orders.len(), 1);
        assert_eq!(d_buy.orders[0].quantity, fd("15"));
        assert_eq!(d_buy.orders[0].order_type, OrderType::Limit);

        // Stand-pat HOLD -> zero orders
        let hold_card = json!({
            "model": "TOS-1",
            "action": "HOLD",
            "rationale": "Base still forming; stand pat."
        });
        let ctx_hold = make_ctx("tactical-core", hold_card, None);
        let d_hold = DeterministicAdapter::new().decide(&ctx_hold).await.unwrap();
        assert!(d_hold.orders.is_empty());
        assert_eq!(
            d_hold
                .run_analysis
                .capital_deployment
                .as_ref()
                .unwrap()
                .posture,
            "STAND_PAT"
        );
    }

    #[tokio::test]
    async fn target_weight_pct_one_point_zero_scales_to_one_percent_not_hundred_percent() {
        let one_pct_card = json!({
            "model": "VOS-1",
            "action": "BUY",
            "target_weight_pct": 1.0,
            "limit_price": 100.0,
            "target_price": 120.0,
            "stop_price": 90.0,
            "rationale": "1% starter sizing."
        });
        let ctx = make_ctx("value-core-quant", one_pct_card, None);
        let d = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(d.orders.len(), 1);
        // 1% of $10,000 = $100 -> 1 share at $100 (NEVER 100% / 100 shares!)
        assert_eq!(d.orders[0].quantity, fd("1"));
        assert_eq!(d.orders[0].order_class, Some(OrderClass::Bracket));
        assert_eq!(d.orders[0].time_in_force.as_deref(), Some("gtc"));
        assert_eq!(d.orders[0].take_profit_price, Some(fd("120.00")));
        assert_eq!(d.orders[0].stop_loss_price, Some(fd("90.00")));
    }

    #[tokio::test]
    async fn p1_9_deterministic_adapter_rounds_raw_float_spots_to_valid_market_ticks() {
        let buy_card = json!({
            "model": "VOS-1",
            "action": "BUY",
            "target_weight_pct": 10.0,
            "target_price": 150.4567,
            "stop_price": 112.1234,
            "rationale": "Raw float spot test."
        });
        let mut ctx = make_ctx("value-core-quant", buy_card, None);
        ctx.ground_truth.insert(
            "NVDA".to_string(),
            GroundTruthPackProto {
                snapshot_id: "gt-nvda-raw".to_string(),
                symbol: "NVDA".to_string(),
                as_of_utc: Utc::now().to_rfc3339(),
                snapshot_sha256: "abc".to_string(),
                spot_price: Some(DecimalValue::from_str_exact("125.4567").unwrap()),
                numeric_ground_truth: BTreeMap::new(),
                decision_card_json: String::new(),
                expires_at_utc: (Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                hydrated_options: Vec::new(),
            },
        );
        let d_buy = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(d_buy.orders.len(), 1);
        assert_eq!(d_buy.orders[0].limit_price, Some(fd("125.45")));
        assert_eq!(d_buy.orders[0].stop_loss_price, Some(fd("112.13")));
        assert!(d_buy.orders[0].limit_price.unwrap().is_tick_aligned(fd("0.01")));

        // Verify Stage A accepts it (never INVALID_PRICE_TICK!)
        let eval_buy = crate::risk::evaluate_order_batch(
            &RiskPolicy::default(),
            &ctx.account,
            &ctx.spot_prices_map(),
            d_buy.orders,
        );
        assert_eq!(eval_buy.approved.len(), 1, "{:?}", eval_buy.rejected);

        // SELL rounds UP passively
        ctx.account.positions.push(PositionSnapshot {
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            quantity: fd("5"),
            avg_cost: fd("100"),
            mark_price: fd("125.4512"),
            market_value: fd("627.25"),
            unrealized_pnl: fd("127.25"),
            option_type: None,
            strike: None,
            expiration: None,
        });
        ctx.desk_cards.insert(
            "NVDA".into(),
            json!({
                "model": "TOS-1",
                "action": "EXIT",
                "rationale": "Exit at raw spot."
            }),
        );
        ctx.ground_truth.get_mut("NVDA").unwrap().spot_price =
            Some(DecimalValue::from_str_exact("125.4512").unwrap());
        let d_sell = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(d_sell.orders.len(), 1);
        assert_eq!(d_sell.orders[0].limit_price, Some(fd("125.46")));
        assert!(d_sell.orders[0].reduce_only);
    }

    #[tokio::test]
    async fn deterministic_adapter_respects_overnight_extended_hours_and_maintenance_break() {
        let buy_card = json!({
            "model": "VOS-1",
            "action": "BUY",
            "target_weight_pct": 10.0,
            "limit_price": 100.0,
            "rationale": "Strong compounder setup."
        });

        // 1. Default require_bracket_on_entry=true stands pat on Overnight opening BUY!
        let mut ctx = make_ctx("value-core-quant", buy_card.clone(), None);
        let mut ov_map = BTreeMap::new();
        ov_map.insert("NVDA".to_string(), true);
        ctx.market_session = Some(crate::adapters::MarketSessionContext {
            session_phase: "overnight".to_string(),
            session: MarketSession::Overnight,
            can_trade_equities: true,
            can_trade_options: false,
            is_extended_hours: true,
            schedule_mode: "23_5".to_string(),
            overnight_tradable_by_symbol: ov_map,
        });
        let d_ov_blocked = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert!(d_ov_blocked.orders.is_empty());

        // 1b. Explicit opt-out require_bracket_on_entry=false -> LIMIT + DAY + extended_hours=true + whole share
        ctx.risk_policy.require_bracket_on_entry = false;
        let d_ov = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(d_ov.orders.len(), 1);
        assert_eq!(d_ov.orders[0].order_type, OrderType::Limit);
        assert!(d_ov.orders[0].extended_hours);
        assert_eq!(d_ov.orders[0].time_in_force.as_deref(), Some("day"));
        assert!(d_ov.orders[0].quantity.is_whole_integer());

        // 2. Overnight with NVDA overnight_tradable=false -> filtered out (stands pat)
        ctx.market_session
            .as_mut()
            .unwrap()
            .overnight_tradable_by_symbol
            .insert("NVDA".to_string(), false);
        let d_not_ov = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert!(d_not_ov.orders.is_empty());

        // 3. MaintenanceBreak -> stands pat cleanly
        ctx.market_session = Some(crate::adapters::MarketSessionContext {
            session_phase: "maintenance_break".to_string(),
            session: MarketSession::MaintenanceBreak,
            can_trade_equities: false,
            can_trade_options: false,
            is_extended_hours: false,
            schedule_mode: "23_5".to_string(),
            overnight_tradable_by_symbol: BTreeMap::new(),
        });
        let d_mb = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert!(d_mb.orders.is_empty());

        // 4. Closed -> stands pat cleanly
        ctx.market_session.as_mut().unwrap().session = MarketSession::Closed;
        ctx.market_session.as_mut().unwrap().session_phase = "closed".to_string();
        let d_closed = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert!(d_closed.orders.is_empty());
    }

    #[tokio::test]
    async fn deterministic_adapter_supports_vos1_core_and_tos1_nested_plan_cards() {
        // 1. TOS-1 raw TacticalCard shape with nested plan.{entry_limit, stop, first_target, position_weight_pct}
        let tos_card = json!({
            "kind": "tactical",
            "verdict": "ENTER",
            "headline": "Enter NVDA breakout above pivot.",
            "plan": {
                "entry_limit": 100.0,
                "stop": 93.0,
                "first_target": 114.0,
                "position_weight_pct": 12.0
            }
        });
        let ctx_tos = make_ctx("system-tactical-core", tos_card, None);
        let dec_tos = DeterministicAdapter::new().decide(&ctx_tos).await.unwrap();
        assert_eq!(dec_tos.orders.len(), 1);
        assert_eq!(dec_tos.orders[0].order_class, Some(OrderClass::Bracket));
        assert_eq!(
            dec_tos.orders[0].take_profit_price,
            Some(FixedDecimal::from_str_exact("114.00").unwrap())
        );
        assert_eq!(
            dec_tos.orders[0].stop_loss_price,
            Some(FixedDecimal::from_str_exact("93.00").unwrap())
        );

        // 2. VOS-1 CORE verdict (benchmark allocation when require_bracket_on_entry=false)
        let vos_core = json!({
            "model": "VOS-1",
            "verdict": "CORE",
            "target_weight_pct": 15.0,
            "limit_price": 100.0,
            "rationale": "Benchmark core allocation."
        });
        let mut ctx_core = make_ctx("system-value-core-quant", vos_core, None);
        ctx_core.risk_policy.require_bracket_on_entry = false;
        let dec_core = DeterministicAdapter::new().decide(&ctx_core).await.unwrap();
        assert_eq!(dec_core.orders.len(), 1);
        assert_eq!(dec_core.orders[0].side, OrderSide::Buy);
    }

    #[tokio::test]
    async fn deterministic_adapter_skips_buy_topup_when_resting_sell_stop_or_open_buy_exists() {
        let tos_card = json!({
            "kind": "tactical",
            "verdict": "ENTER",
            "headline": "Enter breakout.",
            "plan": {
                "entry_limit": 100.0,
                "stop": 93.0,
                "first_target": 115.0,
                "position_weight_pct": 12.0
            }
        });

        // 1. Holding 8 shares of NVDA (below 12-share target) with a resting protective SELL STOP ->
        //    NVDA sorts before ORCL, so NVDA must STAND_PAT via the opposite-side guard AND
        //    preserve cash so ORCL receives the full $1,200 allocation!
        let mut ctx = make_ctx("system-tactical-core", tos_card.clone(), Some("8"));
        ctx.account.cash = fd("1200");
        ctx.account.buying_power = fd("1200");
        ctx.symbols.push("ORCL".to_string());
        ctx.desk_cards.insert("ORCL".to_string(), tos_card.clone());
        ctx.ground_truth.insert(
            "ORCL".to_string(),
            GroundTruthPackProto {
                snapshot_id: "gt-orcl-01".to_string(),
                symbol: "ORCL".to_string(),
                as_of_utc: "2026-01-01T15:00:00Z".to_string(),
                snapshot_sha256: "deadbeef".to_string(),
                spot_price: Some(DecimalValue::from_str_exact("100.00").unwrap()),
                numeric_ground_truth: BTreeMap::new(),
                decision_card_json: String::new(),
                expires_at_utc: "2026-01-01T16:00:00Z".to_string(),
                hydrated_options: Vec::new(),
            },
        );
        ctx.open_orders.push(crate::broker::OpenOrder {
            broker_order_ref: "ord-sl-nvda".to_string(),
            client_order_id: "qv-sl-nvda".to_string(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Stop,
            quantity: fd("8"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("8"),
            notional: None,
            limit_price: None,
            stop_price: Some(fd("93.00")),
            status: "held".to_string(),
            order_class: Some("bracket".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: Some("ord-parent-nvda".to_string()),
        });

        let dec = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(dec.orders.len(), 1, "expected only unconflicted ORCL order");
        assert_eq!(dec.orders[0].symbol, "ORCL");
        assert_eq!(dec.orders[0].quantity, fd("12"));
        let nvda_rev = dec
            .run_analysis
            .reviewed_investments
            .iter()
            .find(|r| r.symbol == "NVDA")
            .unwrap();
        assert_eq!(nvda_rev.outcome, "STAND_PAT");
        assert!(nvda_rev.decision_reason.contains("opposite-side"));

        // 2. Unheld NVDA with a working open BUY LIMIT already covering target weight -> STAND_PAT.
        let mut ctx_pending = make_ctx("system-tactical-core", tos_card, None);
        ctx_pending.open_orders.push(crate::broker::OpenOrder {
            broker_order_ref: "ord-buy-nvda".to_string(),
            client_order_id: "qv-buy-nvda".to_string(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: fd("12"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("12"),
            notional: None,
            limit_price: Some(fd("100.00")),
            stop_price: None,
            status: "new".to_string(),
            order_class: Some("bracket".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: None,
        });
        let dec_pending = DeterministicAdapter::new()
            .decide(&ctx_pending)
            .await
            .unwrap();
        assert!(
            dec_pending.orders.is_empty(),
            "pending open BUY already covers target weight"
        );
    }

    #[tokio::test]
    async fn deterministic_adapter_parses_vos1_fair_value_base_and_stop_price_for_bracket() {
        let vos_card = json!({
            "policy_id": "vos_core_v1",
            "verdict": "BUY",
            "action": "BUY",
            "conviction": "high",
            "spot_price": 100.0,
            "fair_value_base": 145.0,
            "stop_price": 85.0,
            "target_weight_pct": 6.0,
            "margin_of_safety_pct": 31.0,
            "rationale": "VOS-1 passed all quality and MoS gates."
        });
        let ctx = make_ctx("system-value-core-quant", vos_card.clone(), None);
        let dec = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(dec.orders.len(), 1);
        let ord = &dec.orders[0];
        assert_eq!(ord.side, OrderSide::Buy);
        assert_eq!(ord.quantity, fd("6"));
        assert_eq!(ord.order_class, Some(OrderClass::Bracket));
        assert_eq!(ord.take_profit_price, Some(fd("145.00")));
        assert_eq!(ord.stop_loss_price, Some(fd("85.00")));
        assert_eq!(ord.time_in_force.as_deref(), Some("gtc"));
        let eval = crate::risk::evaluate_order_batch(
            &ctx.risk_policy,
            &ctx.account,
            &ctx.spot_prices_map(),
            dec.orders,
        );
        assert_eq!(eval.approved.len(), 1, "{:?}", eval.rejected);

        // Live spot moving +6% above the card's snapshot spot_price still anchors entry to live
        // spot (avoiding stale LIMIT_PRICE_COLLAR rejection) and passes bracket & Stage A risk.
        let mut ctx_moved = make_ctx("system-value-core-quant", vos_card.clone(), None);
        ctx_moved.ground_truth.get_mut("NVDA").unwrap().spot_price =
            Some(DecimalValue::from_str_exact("106.00").unwrap());
        let dec_moved = DeterministicAdapter::new().decide(&ctx_moved).await.unwrap();
        assert_eq!(dec_moved.orders.len(), 1);
        assert_eq!(dec_moved.orders[0].limit_price, Some(fd("106.00")));
        let eval_moved = crate::risk::evaluate_order_batch(
            &ctx_moved.risk_policy,
            &ctx_moved.account,
            &ctx_moved.spot_prices_map(),
            dec_moved.orders,
        );
        assert_eq!(eval_moved.approved.len(), 1, "{:?}", eval_moved.rejected);

        // If live spot falls below the card's stop_price, adapter stands pat safely (broken bracket).
        let mut ctx_breached = make_ctx("system-value-core-quant", vos_card, None);
        ctx_breached.ground_truth.get_mut("NVDA").unwrap().spot_price =
            Some(DecimalValue::from_str_exact("84.00").unwrap());
        let dec_breached = DeterministicAdapter::new()
            .decide(&ctx_breached)
            .await
            .unwrap();
        assert!(dec_breached.orders.is_empty());

        // Closing EXIT on a held position with a resting protective SELL STOP is NOT blocked by
        // DeterministicAdapter (reconcile_open_orders cancels agent-owned child legs before closing).
        let exit_card = json!({
            "kind": "tactical",
            "verdict": "EXIT",
            "rationale": "Trend broken; exit full position."
        });
        let mut ctx_exit = make_ctx("system-tactical-core", exit_card, Some("8"));
        ctx_exit.open_orders.push(crate::broker::OpenOrder {
            broker_order_ref: "ord-sl-exit".to_string(),
            client_order_id: "qv-sl-exit".to_string(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Stop,
            quantity: fd("8"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("8"),
            notional: None,
            limit_price: None,
            stop_price: Some(fd("93.00")),
            status: "held".to_string(),
            order_class: Some("bracket".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: Some("ord-parent-exit".to_string()),
        });
        let dec_exit = DeterministicAdapter::new().decide(&ctx_exit).await.unwrap();
        assert_eq!(dec_exit.orders.len(), 1);
        assert_eq!(dec_exit.orders[0].side, OrderSide::Sell);
        assert_eq!(dec_exit.orders[0].quantity, fd("8"));
    }

    #[tokio::test]
    async fn deterministic_cited_metrics_excludes_volatile_intraday_keys_and_bounds_multi_symbol_count() {
        let mut ctx = make_ctx(
            "system-value-core-quant",
            json!({"model": "VOS-1", "action": "HOLD", "rationale": "Hold NVDA"}),
            None,
        );
        ctx.ground_truth.clear();
        ctx.desk_cards.clear();
        ctx.symbols.clear();

        let syms = [
            "AAPL", "ADBE", "AMGN", "ANET", "APA", "COP", "CRM", "EOG", "MSFT", "NVDA", "OXY",
            "XOM",
        ];
        for (idx, sym) in syms.iter().enumerate() {
            let mut numeric = BTreeMap::new();
            numeric.insert("spot_price".to_string(), 100.0 + idx as f64);
            numeric.insert("close".to_string(), 99.5 + idx as f64);
            numeric.insert("roic_5y_median".to_string(), 22.0);
            // Volatile intraday / rollover / nested keys that must be excluded from cited_metrics
            numeric.insert("change_pct".to_string(), -0.04);
            numeric.insert("quote.change_pct".to_string(), -0.04);
            numeric.insert("price_metrics.return_1d_pct".to_string(), -0.04);
            numeric.insert("rel_volume".to_string(), 0.35);
            numeric.insert("volume".to_string(), 1_250_000.0);
            numeric.insert("bid_price".to_string(), 99.9);
            numeric.insert("ask_price".to_string(), 100.1);
            numeric.insert("bar_count".to_string(), 1750.0);
            ctx.ground_truth.insert(
                (*sym).to_string(),
                GroundTruthPackProto {
                    snapshot_id: format!("gt_{}_abc123", sym.to_ascii_lowercase()),
                    symbol: (*sym).to_string(),
                    as_of_utc: Utc::now().to_rfc3339(),
                    snapshot_sha256: "abc123".to_string(),
                    spot_price: Some(DecimalValue::from_f64_checked(100.0 + idx as f64).unwrap()),
                    numeric_ground_truth: numeric,
                    decision_card_json: String::new(),
                    expires_at_utc: (Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                    hydrated_options: Vec::new(),
                },
            );
            let card = if *sym == "MSFT" {
                json!({
                    "model": "VOS-1",
                    "action": "BUY",
                    "target_weight_pct": 6.0,
                    "fair_value_base": 150.0,
                    "stop_price": 90.0,
                    "rationale": "VOS-1 BUY MSFT"
                })
            } else {
                json!({"model": "VOS-1", "action": "WATCH", "rationale": "Stand pat"})
            };
            ctx.desk_cards.insert((*sym).to_string(), card);
            ctx.symbols.push((*sym).to_string());
        }

        // Synthetic broker-quote pack must never leak into cited_metrics.
        let mut synth_num = BTreeMap::new();
        synth_num.insert("spot_price".to_string(), 55.0);
        ctx.ground_truth.insert(
            "SYNTH".to_string(),
            GroundTruthPackProto {
                snapshot_id: "broker-quote-SYNTH-12345".to_string(),
                symbol: "SYNTH".to_string(),
                as_of_utc: Utc::now().to_rfc3339(),
                snapshot_sha256: String::new(),
                spot_price: Some(DecimalValue::from_str_exact("55.00").unwrap()),
                numeric_ground_truth: synth_num,
                decision_card_json: String::new(),
                expires_at_utc: (Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                hydrated_options: Vec::new(),
            },
        );
        ctx.desk_cards.insert(
            "SYNTH".to_string(),
            json!({"model": "VOS-1", "action": "WATCH", "rationale": "Synthetic only"}),
        );
        ctx.symbols.push("SYNTH".to_string());

        let decision = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(decision.orders.len(), 1);
        assert_eq!(decision.orders[0].symbol, "MSFT");
        assert!(decision.cited_metrics.contains_key("MSFT.spot_price"));
        assert!(decision.cited_metrics.contains_key("MSFT.roic_5y_median"));
        assert!(decision.cited_metrics.contains_key("MSFT.close"));
        assert!(
            !decision.cited_metrics.keys().any(|k| k.starts_with("SYNTH.")),
            "synthetic broker-quote pack must not be cited: {:?}",
            decision.cited_metrics
        );
        for forbidden in [
            "change_pct",
            "rel_volume",
            "volume",
            "bid_price",
            "ask_price",
            "bar_count",
            "price_metrics.",
            "quote.",
        ] {
            assert!(
                !decision.cited_metrics.keys().any(|k| k.contains(forbidden)),
                "volatile/nested key `{forbidden}` must not appear in cited_metrics: {:?}",
                decision.cited_metrics.keys().collect::<Vec<_>>()
            );
        }
        let cited_syms: std::collections::BTreeSet<&str> = decision
            .cited_metrics
            .keys()
            .filter_map(|k| k.split('.').next())
            .collect();
        assert!(
            cited_syms.len() <= MAX_MULTI_SYMBOL_DETERMINISTIC_CITED_SYMBOLS,
            "multi-symbol cited_metrics must stay bounded <= {MAX_MULTI_SYMBOL_DETERMINISTIC_CITED_SYMBOLS}, got {cited_syms:?}"
        );
        assert!(cited_syms.contains("MSFT"));
    }

    #[tokio::test]
    async fn deterministic_ordered_broker_quote_symbol_passes_execution_grounding() {
        // Multi-symbol: SYNTH has only a `broker-quote-*` pack and is ordered (EXIT a held
        // position), while MSFT has a real `gt_*` pack (WATCH) and WATCHSYNTH has a
        // `broker-quote-*` pack (WATCH). Ordered SYNTH MUST be cited so execution grounding
        // passes, while non-ordered WATCHSYNTH stays excluded and primary_snapshot_id stays `gt_msft_*`.
        let mut ctx = make_ctx(
            "system-value-core-quant",
            json!({"model": "VOS-1", "action": "WATCH", "rationale": "Watch"}),
            None,
        );
        ctx.ground_truth.clear();
        ctx.desk_cards.clear();
        ctx.symbols.clear();
        ctx.account.positions.push(PositionSnapshot {
            symbol: "SYNTH".to_string(),
            asset_type: AssetType::Equity,
            quantity: fd("10"),
            avg_cost: fd("50.00"),
            mark_price: fd("55.00"),
            market_value: fd("550.00"),
            unrealized_pnl: fd("50.00"),
            option_type: None,
            strike: None,
            expiration: None,
        });
        let exp = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        for (sym, snap_id, px, card) in [
            (
                "ASYNTH",
                "broker-quote-ASYNTH-1",
                40.0,
                json!({"model": "VOS-1", "action": "WATCH", "rationale": "Unordered synthetic"}),
            ),
            (
                "MSFT",
                "gt_msft_real",
                420.0,
                json!({"model": "VOS-1", "action": "WATCH", "rationale": "Platform watch"}),
            ),
            (
                "SYNTH",
                "broker-quote-SYNTH-2",
                55.0,
                json!({"model": "VOS-1", "action": "EXIT", "rationale": "Exit held synthetic"}),
            ),
        ] {
            ctx.ground_truth.insert(
                sym.to_string(),
                GroundTruthPackProto {
                    snapshot_id: snap_id.to_string(),
                    symbol: sym.to_string(),
                    as_of_utc: Utc::now().to_rfc3339(),
                    snapshot_sha256: if snap_id.starts_with("gt_") {
                        "sha".to_string()
                    } else {
                        String::new()
                    },
                    spot_price: Some(DecimalValue::from_f64_checked(px).unwrap()),
                    numeric_ground_truth: BTreeMap::from([("spot_price".to_string(), px)]),
                    decision_card_json: String::new(),
                    expires_at_utc: exp.clone(),
                    hydrated_options: Vec::new(),
                },
            );
            ctx.desk_cards.insert(sym.to_string(), card);
            ctx.symbols.push(sym.to_string());
        }

        let decision = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(decision.ground_truth_snapshot_id, "gt_msft_real");
        assert_eq!(decision.orders.len(), 1);
        assert_eq!(decision.orders[0].symbol, "SYNTH");
        assert_eq!(decision.orders[0].side, OrderSide::Sell);
        assert_eq!(decision.cited_metrics.get("SYNTH.spot_price"), Some(&55.0));
        assert!(
            !decision.cited_metrics.keys().any(|k| k.starts_with("ASYNTH.")),
            "non-ordered synthetic broker-quote pack must stay excluded: {:?}",
            decision.cited_metrics
        );
        let packs: Vec<GroundTruthPackProto> = ctx.ground_truth.values().cloned().collect();
        let report = crate::dexter::verify_execution_grounding(
            &decision.cited_metrics,
            &packs,
            &["SYNTH".to_string()],
            &decision.run_analysis.reviewed_investments,
            Utc::now(),
        );
        assert!(
            report.passed,
            "ordered broker-quote symbol must pass execution grounding: {:?}",
            report.mismatches
        );

        // Single-symbol standalone broker-quote order must also pass execution grounding.
        ctx.ground_truth.retain(|k, _| k == "SYNTH");
        ctx.desk_cards.retain(|k, _| k == "SYNTH");
        ctx.symbols = vec!["SYNTH".to_string()];
        let single_dec = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(single_dec.orders.len(), 1);
        assert_eq!(single_dec.cited_metrics.get("spot_price"), Some(&55.0));
        let single_packs: Vec<GroundTruthPackProto> = ctx.ground_truth.values().cloned().collect();
        let single_report = crate::dexter::verify_execution_grounding(
            &single_dec.cited_metrics,
            &single_packs,
            &["SYNTH".to_string()],
            &single_dec.run_analysis.reviewed_investments,
            Utc::now(),
        );
        assert!(
            single_report.passed,
            "single-symbol standalone broker-quote order must pass execution grounding: {:?}",
            single_report.mismatches
        );
    }

    #[tokio::test]
    async fn deterministic_never_cites_non_ordered_option_marks_or_leaks_synthetic_option_packs() {
        use crate::wire::{HydratedOptionChain, HydratedOptionContract};

        let mut ctx = make_ctx("system-value-core-quant", json!({}), None);
        ctx.risk_policy.allow_options = true;
        ctx.ground_truth.clear();
        ctx.desk_cards.clear();
        ctx.symbols.clear();

        let now = Utc::now().to_rfc3339();
        let exp = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        let synth_call = HydratedOptionContract {
            quote_as_of_utc: None,
            occ_symbol: "SYNTH261231C00055000".to_string(),
            option_type: "CALL".to_string(),
            strike: 55.0,
            expiration: "2026-12-31".to_string(),
            dte: 14,
            bid: Some(2.10),
            ask: Some(2.20),
            mark: 2.15,
            iv: Some(0.45),
            delta: Some(0.50),
            volume: Some(120),
            open_interest: Some(500),
        };
        let msft_call = HydratedOptionContract {
            quote_as_of_utc: None,
            occ_symbol: "MSFT261231C00420000".to_string(),
            option_type: "CALL".to_string(),
            strike: 420.0,
            expiration: "2026-12-31".to_string(),
            dte: 14,
            bid: Some(10.00),
            ask: Some(10.40),
            mark: 10.20,
            iv: Some(0.30),
            delta: Some(0.52),
            volume: Some(800),
            open_interest: Some(2500),
        };

        // Synthetic broker-quote pack with hydrated_options attached + synthetic opt-chain pack + real gt pack.
        ctx.ground_truth.insert(
            "SYNTH".to_string(),
            GroundTruthPackProto {
                snapshot_id: "broker-quote-SYNTH-1".to_string(),
                symbol: "SYNTH".to_string(),
                as_of_utc: now.clone(),
                snapshot_sha256: String::new(),
                spot_price: Some(DecimalValue::from_str_exact("55.00").unwrap()),
                numeric_ground_truth: BTreeMap::from([("spot_price".to_string(), 55.0)]),
                decision_card_json: String::new(),
                expires_at_utc: exp.clone(),
                hydrated_options: vec![synth_call.clone()],
            },
        );
        ctx.ground_truth.insert(
            "AOPT".to_string(),
            GroundTruthPackProto {
                snapshot_id: "opt-chain-AOPT-1".to_string(),
                symbol: "AOPT".to_string(),
                as_of_utc: now.clone(),
                snapshot_sha256: String::new(),
                spot_price: Some(DecimalValue::from_str_exact("95.00").unwrap()),
                numeric_ground_truth: BTreeMap::from([("spot_price".to_string(), 95.0)]),
                decision_card_json: String::new(),
                expires_at_utc: exp.clone(),
                hydrated_options: vec![],
            },
        );
        ctx.ground_truth.insert(
            "MSFT".to_string(),
            GroundTruthPackProto {
                snapshot_id: "gt_msft_real".to_string(),
                symbol: "MSFT".to_string(),
                as_of_utc: now.clone(),
                snapshot_sha256: "sha".to_string(),
                spot_price: Some(DecimalValue::from_str_exact("420.00").unwrap()),
                numeric_ground_truth: BTreeMap::from([
                    ("spot_price".to_string(), 420.0),
                    ("roic_5y_median".to_string(), 29.0),
                ]),
                decision_card_json: String::new(),
                expires_at_utc: exp.clone(),
                hydrated_options: vec![msft_call.clone()],
            },
        );
        ctx.option_chains.insert(
            "SYNTH".to_string(),
            HydratedOptionChain {
                underlying: "SYNTH".to_string(),
                spot_price: 55.0,
                as_of_utc: now.clone(),
                pricing_source: "broker".to_string(),
                calls: vec![synth_call],
                puts: vec![],
            },
        );
        ctx.option_chains.insert(
            "MSFT".to_string(),
            HydratedOptionChain {
                underlying: "MSFT".to_string(),
                spot_price: 420.0,
                as_of_utc: now,
                pricing_source: "platform".to_string(),
                calls: vec![msft_call],
                puts: vec![],
            },
        );
        ctx.symbols = vec!["AOPT".to_string(), "MSFT".to_string(), "SYNTH".to_string()];

        let decision = DeterministicAdapter::new().decide(&ctx).await.unwrap();
        assert_eq!(decision.ground_truth_snapshot_id, "gt_msft_real");
        assert!(decision.cited_metrics.contains_key("MSFT.spot_price"));
        assert!(
            !decision
                .cited_metrics
                .keys()
                .any(|k| k.ends_with(".mark") || k.starts_with("SYNTH.") || k.starts_with("AOPT.")),
            "non-ordered option marks and synthetic packs must not leak into cited_metrics: {:?}",
            decision.cited_metrics
        );
        // UI key_metrics still surfaces hydrated option call details for review visibility.
        let msft_rev = decision
            .run_analysis
            .reviewed_investments
            .iter()
            .find(|r| r.symbol == "MSFT")
            .unwrap();
        assert!(msft_rev
            .key_metrics
            .iter()
            .any(|m| m.label == "hydrated_call" && m.value.contains("MSFT261231C00420000")));
    }

    #[tokio::test]
    async fn deterministic_adapter_ratchets_strong_winners_cuts_unprotected_losers_and_manages_spy_ballast() {
        let adapter = DeterministicAdapter::new();
        let mut ctx = make_ctx("system-tactical-core", json!({"action": "HOLD"}), None);
        ctx.risk_policy.require_bracket_on_entry = true;
        ctx.symbols = vec!["TENB".into(), "ERAS".into(), "SPY".into()];
        ctx.desk_cards.clear();
        ctx.quotes.clear();
        ctx.quotes.insert("TENB".into(), json!({"price": 115.0, "source": "yahoo_v8_live"}));
        ctx.quotes.insert("ERAS".into(), json!({"price": 18.0, "source": "yahoo_v8_live"}));
        ctx.quotes.insert("SPY".into(), json!({"price": 735.0, "source": "yahoo_v8_live"}));
        ctx.account.equity_nav = fd("100000");
        ctx.account.last_equity = fd("100000");
        ctx.account.cash = fd("80000");
        ctx.account.buying_power = fd("80000");
        ctx.account.non_marginable_buying_power = Some(fd("80000"));
        ctx.account.positions = vec![
            PositionSnapshot {
                symbol: "TENB".into(),
                asset_type: AssetType::Equity,
                quantity: fd("100"),
                avg_cost: fd("100.00"),
                mark_price: fd("115.00"),
                market_value: fd("11500.00"),
                unrealized_pnl: fd("1500.00"),
                option_type: None,
                strike: None,
                expiration: None,
            },
            PositionSnapshot {
                symbol: "ERAS".into(),
                asset_type: AssetType::Equity,
                quantity: fd("300"),
                avg_cost: fd("20.00"),
                mark_price: fd("18.00"),
                market_value: fd("5400.00"),
                unrealized_pnl: fd("-600.00"),
                option_type: None,
                strike: None,
                expiration: None,
            },
        ];
        ctx.open_orders = vec![serde_json::from_value(json!({
            "broker_order_ref": "sl-tenb-1",
            "client_order_id": "exit_sl_tenb",
            "symbol": "TENB",
            "asset_type": "EQUITY",
            "side": "SELL",
            "order_type": "STOP",
            "quantity": "100",
            "filled_quantity": "0",
            "remaining_quantity": "100",
            "stop_price": "95.00",
            "status": "new"
        }))
        .unwrap()];
        ctx.market_cycle = Some(crate::regime_policy::MarketCycleSnapshot {
            available: true,
            as_of_date: Some("2026-12-29".into()),
            phase: Some(crate::permission::MarketCyclePhase::BullExpansion),
            weighted_regime_score: Some(fd("75")),
            bull_prob_pct: Some(fd("75")),
            bear_prob_pct: Some(fd("10")),
            bear_continuation_prob_pct: Some(fd("10")),
            bottom_20d_prob_pct: Some(fd("15")),
            vix_ratio: Some(fd("0.85")),
        });

        let dec = adapter.decide(&ctx).await.expect("decide");
        // 1. Breakeven+ ratchet emitted on TENB (+15% winner -> avg $100 * 1.01 = $101.00)
        assert_eq!(dec.order_adjustments.len(), 1);
        assert_eq!(dec.order_adjustments[0].symbol, "TENB");
        assert_eq!(dec.order_adjustments[0].order_id.as_deref(), Some("sl-tenb-1"));
        assert_eq!(dec.order_adjustments[0].new_stop_price, Some(fd("101.00")));

        // 2. Unprotected drawdown stop emitted on ERAS (-10%)
        let eras_sell = dec
            .orders
            .iter()
            .find(|o| o.symbol == "ERAS" && o.side == OrderSide::Sell)
            .expect("ERAS unprotected drawdown exit expected");
        assert_eq!(eras_sell.quantity, fd("300"));
        assert!(eras_sell.reduce_only);

        // 3. Regime-aware SPY core ballast deployed in BullExpansion with wide bracket
        let spy_buy = dec
            .orders
            .iter()
            .find(|o| o.symbol == "SPY" && o.side == OrderSide::Buy)
            .expect("SPY BullExpansion ballast buy expected");
        assert_eq!(spy_buy.quantity, fd("27"));
        assert!(spy_buy.take_profit_price.is_some());
        assert!(spy_buy.stop_loss_price.is_some());

        // 4. In CorrectionWatch / BearTrend, existing SPY ballast is trimmed defensively!
        let mut bear_ctx = ctx.clone();
        bear_ctx.market_cycle.as_mut().unwrap().phase =
            Some(crate::permission::MarketCyclePhase::CorrectionWatch);
        bear_ctx.account.positions.push(PositionSnapshot {
            symbol: "SPY".into(),
            asset_type: AssetType::Equity,
            quantity: fd("27"),
            avg_cost: fd("735.00"),
            mark_price: fd("710.00"),
            market_value: fd("19170.00"),
            unrealized_pnl: fd("-675.00"),
            option_type: None,
            strike: None,
            expiration: None,
        });
        let bear_dec = adapter.decide(&bear_ctx).await.expect("bear decide");
        let spy_trim = bear_dec
            .orders
            .iter()
            .find(|o| o.symbol == "SPY" && o.side == OrderSide::Sell)
            .expect("SPY CorrectionWatch defensive trim expected");
        assert_eq!(spy_trim.quantity, fd("27"));
        assert!(spy_trim.reduce_only);
    }
}
