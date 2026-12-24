//! Deterministic mandate isolation and horizon-specific entry guardrails mirroring `src/mandate.rs`
//! so `examples/ai_benchmark` preserves exact separation between `ShortTerm` and `LongTerm` desks
//! without modifying `SOURCES`.

use quant_agent::cedar_guard::authorize_mcp_tool_call;
use quant_agent::decimal::FixedDecimal;
use quant_agent::mandate::Mandate;
use quant_agent::risk::{OrderIntent, OrderSide, RiskEvalContext};
use quant_agent::symbols::{symbol_aliases, symbols_equal};
use quant_agent::wire::GroundTruthPackProto;
use serde_json::Value;

pub const SHORT_TERM_MCP_TOOLS: &[&str] = &[
    "quantvibe_get_quotes",
    "quantvibe_get_candlestick",
    "quantvibe_discover_opportunities",
    "quantvibe_get_options_chain",
    "quantvibe_get_ground_truth",
    "quantvibe_get_tactical_card",
    "quantvibe_get_agent_watchlist",
    "quantvibe_get_agent_focus",
    "quantvibe_get_template",
];

pub const LONG_TERM_MCP_TOOLS: &[&str] = &[
    "quantvibe_get_quotes",
    "quantvibe_discover_opportunities",
    "quantvibe_get_ground_truth",
    "quantvibe_get_desk_card",
    "quantvibe_get_agent_watchlist",
    "quantvibe_get_agent_focus",
    "quantvibe_get_template",
];

pub fn allowed_mcp_tools(mandate: Mandate) -> &'static [&'static str] {
    match mandate {
        Mandate::ShortTerm => SHORT_TERM_MCP_TOOLS,
        Mandate::LongTerm => LONG_TERM_MCP_TOOLS,
    }
}

pub fn permits_tool(mandate: Mandate, tool_name: &str) -> bool {
    allowed_mcp_tools(mandate).contains(&tool_name)
}

pub fn authorize_mandate_mcp_tool(
    agent_id: &str,
    mandate: Mandate,
    tool_name: &str,
) -> Result<(), String> {
    let allowed = allowed_mcp_tools(mandate);
    authorize_mcp_tool_call(agent_id, tool_name, allowed, false, false).map(|_| ())
}

pub fn discovery_lens(mandate: Mandate) -> &'static str {
    match mandate {
        Mandate::ShortTerm => "short_term_alpha",
        Mandate::LongTerm => "value",
    }
}

fn opposite_prefixes(mandate: Mandate) -> &'static [&'static str] {
    match mandate {
        Mandate::ShortTerm => &[
            "vos1",
            "vos_1",
            "vos_card",
            "value_card",
            "value",
            "long_term",
            "valuation_card",
        ],
        Mandate::LongTerm => &[
            "tos1",
            "tos_1",
            "tos_card",
            "tactical",
            "tactical_card",
            "short_term",
        ],
    }
}

fn recognizes_tag(mandate: Mandate, key: &str) -> bool {
    let key = key.trim().to_ascii_lowercase().replace('-', "_");
    match mandate {
        Mandate::ShortTerm => {
            matches!(key.as_str(), "tos1" | "tos_1" | "short_term" | "tactical")
                || key.starts_with("short_term_")
                || key.starts_with("tactical_")
                || key.starts_with("tos_")
        }
        Mandate::LongTerm => {
            matches!(key.as_str(), "vos1" | "vos_1" | "long_term" | "value")
                || key.starts_with("long_term_")
                || key.starts_with("value_")
                || key.starts_with("vos_")
        }
    }
}

pub fn same_desk_field(mandate: Mandate, field: &str) -> bool {
    let lower = field.to_ascii_lowercase().replace('-', "_");
    !lower.split('.').any(|k| {
        opposite_prefixes(mandate).iter().any(|&prefix| {
            k == prefix || k.strip_prefix(prefix).is_some_and(|s| s.starts_with('_'))
        }) || matches!(
            k,
            "future_prediction"
                | "goal_hit_probability_pct"
                | "rebound_probability_pct"
                | "evidence_pack"
                | "strategy_pool_items"
                | "bound_strategies"
                | "focus_strategy"
        ) || match mandate {
            Mandate::ShortTerm => matches!(
                k,
                "valuation" | "fair_value_base" | "margin_of_safety_pct" | "intrinsic_value"
            ),
            Mandate::LongTerm => matches!(
                k,
                "trend_template"
                    | "setup"
                    | "relative_strength"
                    | "short_term_trade_plan"
                    | "hydrated_options"
                    | "option_chains"
                    | "quick_summary"
                    | "discovery_quick_summary"
                    | "discovery_rank_bucket"
                    | "return_1d_pct"
                    | "return_5d_pct"
                    | "sma_20"
                    | "overnight_trend"
            ),
        }
    })
}

pub fn clean_value(mandate: Mandate, node: &mut Value) {
    match node {
        Value::Array(items) => {
            for child in items.iter_mut() {
                clean_value(mandate, child);
            }
            items.retain(|item| !item.is_null());
        }
        Value::Object(map) => {
            let opposite = match mandate {
                Mandate::ShortTerm => Mandate::LongTerm,
                Mandate::LongTerm => Mandate::ShortTerm,
            };
            if [
                "model",
                "horizon",
                "kind",
                "policy_id",
                "desk",
                "strategy",
                "engine",
            ]
            .iter()
            .filter_map(|k| map.get(*k)?.as_str())
            .any(|tag| recognizes_tag(opposite, tag))
            {
                *node = Value::Null;
                return;
            }
            map.retain(|key, child| {
                if key == "value" && !child.is_object() && !child.is_array() {
                    return true;
                }
                if !same_desk_field(mandate, key) {
                    return false;
                }
                clean_value(mandate, child);
                !child.is_null()
            });
        }
        _ => {}
    }
}

pub fn project_card(
    mandate: Mandate,
    raw: &Value,
    symbol: &str,
    trusted_source: bool,
) -> Option<Value> {
    let obj = raw.as_object()?;
    if let Some(s) = obj.get("symbol") {
        if !symbols_equal(s.as_str()?, symbol) {
            return None;
        }
    }
    let other = match mandate {
        Mandate::ShortTerm => Mandate::LongTerm,
        Mandate::LongTerm => Mandate::ShortTerm,
    };
    let mut identified = trusted_source;
    for key in [
        "model",
        "horizon",
        "kind",
        "policy_id",
        "desk",
        "strategy",
        "engine",
    ] {
        if let Some(tag) = obj.get(key).and_then(Value::as_str) {
            if recognizes_tag(other, tag) {
                return None;
            }
            identified |= recognizes_tag(mandate, tag);
        }
    }
    let keys: &[&str] = match mandate {
        Mandate::ShortTerm => &["tos1", "tos_1", "tos_card", "tactical_card", "tactical"],
        Mandate::LongTerm => &[
            "vos1",
            "vos_1",
            "vos_card",
            "value_card",
            "valuation_card",
            "value",
        ],
    };
    for key in keys {
        if let Some(child) = obj.get(*key).filter(|v| v.is_object()) {
            return project_card(mandate, child, symbol, true);
        }
    }
    for key in ["decision_card", "card", "data", "result"] {
        if let Some(child) = obj.get(key).filter(|v| v.is_object()) {
            return project_card(mandate, child, symbol, identified);
        }
    }
    if !identified
        || opposite_prefixes(mandate)
            .iter()
            .any(|k| obj.get(*k).is_some_and(Value::is_object))
    {
        return None;
    }
    let mut card = raw.clone();
    clean_value(mandate, &mut card);
    Some(card)
}

pub fn scope_ground_truth_pack(mandate: Mandate, symbol: &str, pack: &mut GroundTruthPackProto) {
    if mandate == Mandate::LongTerm {
        pack.hydrated_options.clear();
    }
    if let Ok(raw) = serde_json::from_str::<Value>(&pack.decision_card_json) {
        // Mirror src/mandate.rs::embedded: preserve causal observation objects containing
        // `bars_count` and `metrics` (keeping only safe metadata and same-desk numeric metrics).
        if let Some(obj) = raw.as_object() {
            if obj
                .get("symbol")
                .is_some_and(|s| !s.as_str().is_some_and(|s| symbols_equal(s, symbol)))
            {
                pack.decision_card_json.clear();
            } else if obj.contains_key("bars_count") && obj.contains_key("metrics") {
                let mut metrics = obj
                    .get("metrics")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                metrics.retain(|k, v| same_desk_field(mandate, k) && v.is_number());
                let mut data = obj.clone();
                data.retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "symbol"
                            | "as_of_date"
                            | "bars_count"
                            | "is_inverse_etf"
                            | "signed_leverage"
                    )
                });
                data.insert("metrics".into(), Value::Object(metrics));
                pack.decision_card_json = Value::Object(data).to_string();
            } else {
                pack.decision_card_json = project_card(mandate, &raw, symbol, false)
                    .map(|v| v.to_string())
                    .unwrap_or_default();
            }
        } else {
            pack.decision_card_json.clear();
        }
    } else {
        pack.decision_card_json.clear();
    }
    pack.numeric_ground_truth
        .retain(|k, _| same_desk_field(mandate, k));
}

/// Applies the mandate-specific opening-entry veto matching `src/mandate.rs::entry_veto`.
/// Only called for risk-increasing entries; never blocks protective exits.
pub fn mandate_entry_veto(
    mandate: Mandate,
    order: &OrderIntent,
    entry: FixedDecimal,
    min_rr: FixedDecimal,
    ctx: &RiskEvalContext<'_>,
) -> Option<(&'static str, &'static str)> {
    match mandate {
        Mandate::ShortTerm => {
            let (Some(target), Some(stop)) = (order.take_profit_price, order.stop_loss_price)
            else {
                return Some((
                    "TACTICAL_PLAN_REQUIRED",
                    "A tactical entry requires both target and invalidation prices",
                ));
            };
            let quote = symbol_aliases(&order.symbol)
                .iter()
                .find_map(|s| ctx.live_quotes.get(s));
            let spread = match (
                quote.and_then(|q| q.bid_price),
                quote.and_then(|q| q.ask_price),
            ) {
                (Some(bid), Some(ask)) if bid.is_positive() && ask >= bid => {
                    ask.checked_sub(bid).ok()
                }
                _ => None,
            };
            let Some(spread) = spread else {
                return Some((
                    "TACTICAL_SPREAD_UNAVAILABLE",
                    "A tactical entry requires an uncrossed two-sided quote",
                ));
            };
            let (reward, risk) = match order.side {
                OrderSide::Buy => (target.checked_sub(entry), entry.checked_sub(stop)),
                OrderSide::Sell => (entry.checked_sub(target), stop.checked_sub(entry)),
            };
            if !risk.as_ref().is_ok_and(|r| r.is_positive())
                || !reward.as_ref().is_ok_and(|r| r.is_positive())
                || !min_rr.is_positive()
            {
                return Some((
                    "TACTICAL_PLAN_INVALID",
                    "Both gross risk and reward must be strictly positive",
                ));
            }
            let net_reward = reward.and_then(|r| r.checked_sub(spread));
            let hurdle = risk
                .and_then(|r| r.checked_add(spread))
                .and_then(|r| r.checked_mul(min_rr));
            if !matches!((net_reward, hurdle), (Ok(r), Ok(h)) if h.is_positive() && r >= h) {
                return Some((
                    "TACTICAL_NET_PAYOFF",
                    "Reward after a round-trip spread does not cover the configured risk multiple",
                ));
            }
            None
        }
        Mandate::LongTerm if order.side == OrderSide::Buy => {
            let root = symbol_underlying_root(&order.symbol);
            let aliases = symbol_aliases(&root);
            let raw = aliases.iter().find_map(|k| ctx.desk_cards?.get(k));
            let embedded = aliases.iter().find_map(|k| {
                let pack = ctx.ground_truth?.get(k)?;
                let doc: Value = serde_json::from_str(&pack.decision_card_json).ok()?;
                project_card(mandate, &doc, &root, false)
            });
            let Some(card) = raw
                .map(|v| project_card(mandate, v, &root, true))
                .unwrap_or(embedded)
            else {
                return Some((
                    "LONG_TERM_CARD_CONFLICT",
                    "Long-term evidence is missing or incompatible with the instrument",
                ));
            };
            if card
                .get("vetoes")
                .and_then(Value::as_array)
                .is_some_and(|v| !v.is_empty())
                || ["verdict", "action"].iter().any(|key| {
                    card.get(key).and_then(Value::as_str).is_some_and(|s| {
                        matches!(
                            s.trim().to_ascii_uppercase().as_str(),
                            "TOO_HARD" | "AVOID" | "REJECT" | "EXIT" | "SELL"
                        )
                    })
                })
            {
                return Some((
                    "LONG_TERM_DESK_VETO",
                    "Resolve the value desk's adverse evidence before adding exposure",
                ));
            }
            let mut has_margin = false;
            for margin in [
                card.get("margin_of_safety_pct"),
                card.pointer("/valuation/margin_of_safety_pct"),
            ]
            .into_iter()
            .flatten()
            .filter(|m| !m.is_null())
            {
                has_margin = true;
                if !margin.as_f64().is_some_and(|n| n.is_finite() && n > 0.0) {
                    return Some((
                        "LONG_TERM_MARGIN_OF_SAFETY",
                        "Reported margin of safety must be valid and positive",
                    ));
                }
            }
            // Mirror src/mandate.rs:425-440: ETFs and CORE ownership holdings are exempt from
            // requiring a company margin_of_safety_pct when none is reported.
            let is_etf_card = ["kind", "asset_type"].iter().any(|k| {
                card.get(*k)
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("etf"))
            });
            let is_core = card
                .get("verdict")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("core"));
            let fund_exempt = order.asset_type == quant_agent::risk::AssetType::Etf && is_etf_card;
            if !has_margin && !fund_exempt && !is_core {
                return Some((
                    "LONG_TERM_MARGIN_OF_SAFETY",
                    "Long-term entry requires a positive reported margin of safety",
                ));
            }
            // Mirror src/mandate.rs:441-458: a near-term expiry cannot express the multi-quarter
            // ownership mandate (enforced unconditionally here, matching the strict live checks above).
            if order.asset_type == quant_agent::risk::AssetType::Option {
                let today = ctx
                    .now_utc
                    .with_timezone(&chrono_tz::America::New_York)
                    .date_naive();
                let expiry =
                    quant_agent::broker::alpaca::parse_occ_option_symbol_full(&order.symbol)
                        .and_then(|(_, _, _, d)| {
                            chrono::NaiveDate::parse_from_str(&d, "%Y-%m-%d").ok()
                        });
                let earliest = today.checked_add_months(chrono::Months::new(6));
                if !matches!((expiry, earliest), (Some(d), Some(min)) if d >= min) {
                    return Some((
                        "LONG_TERM_EXPIRY",
                        "Live long-term contracts must span at least two quarters",
                    ));
                }
            }
            None
        }
        Mandate::LongTerm => None,
    }
}

/// Mirrors `pub(crate) fn quant_agent::risk::symbol_underlying_root` using the public OCC parser
/// so `examples/ai_benchmark` stays aligned with `src/mandate.rs` without widening `src/risk.rs`.
pub fn symbol_underlying_root(sym: &str) -> String {
    if let Some((root, _, _, _)) = quant_agent::broker::alpaca::parse_occ_option_symbol_full(sym) {
        quant_agent::symbols::canonicalize_symbol(&root)
    } else {
        quant_agent::symbols::canonicalize_symbol(sym)
    }
}
