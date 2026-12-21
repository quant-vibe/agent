//! Horizon-specific decision inputs. The execution and audit layers keep the original snapshots.
use crate::adapters::{capital_productivity_prompt_banner, CycleContext, EffectiveBuyFundsSummary};
use crate::config::AgentConfig;
use crate::decimal::FixedDecimal;
use crate::quantvibe_client::{QuantVibeClient, QuantVibeClientError};
use crate::risk::{AssetType, InvestedCapitalCapState, OrderIntent, OrderSide, RiskEvalContext};
use crate::symbols::{canonicalize_symbol, symbol_aliases, symbols_equal};
use crate::wire::GroundTruthPackProto;
use serde_json::Value;
use std::borrow::Cow;

#[derive(
    Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Mandate {
    ShortTerm,
    LongTerm,
}

impl std::fmt::Display for Mandate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.canonical_slug())
    }
}

impl Mandate {
    pub fn canonical_slug(self) -> &'static str {
        match self {
            Self::ShortTerm => "system-short-term-alpha",
            Self::LongTerm => "system-long-term-player",
        }
    }
    pub fn from_slug(slug: &str) -> Option<Self> {
        let normalized = AgentConfig::normalize_template_slug(slug);
        [Self::ShortTerm, Self::LongTerm]
            .into_iter()
            .find(|m| m.canonical_slug() == normalized)
    }

    pub(crate) fn configured_slug(config: &AgentConfig) -> anyhow::Result<String> {
        if let Some(file) = &config.strategy_file {
            let template =
                crate::templates::parse_template_markdown(&std::fs::read_to_string(file)?)?;
            return Ok(AgentConfig::normalize_template_slug(&template.slug));
        }
        Ok(config.normalized_template_slug())
    }

    pub(crate) fn permits_tool(self, name: &str) -> bool {
        match self {
            Self::ShortTerm => name != "quantvibe_get_desk_card",
            Self::LongTerm => !matches!(
                name,
                "quantvibe_get_tactical_card"
                    | "quantvibe_get_candlestick"
                    | "quantvibe_get_options_chain"
            ),
        }
    }

    pub(crate) fn discovery(self) -> &'static str {
        match self {
            Self::ShortTerm => "short_term_alpha",
            Self::LongTerm => "value",
        }
    }

    fn opposite(self) -> &'static [&'static str] {
        match self {
            Self::ShortTerm => &[
                "vos1",
                "vos_1",
                "vos_card",
                "value_card",
                "value",
                "long_term",
                "valuation_card",
            ],
            Self::LongTerm => &[
                "tos1",
                "tos_1",
                "tos_card",
                "tactical",
                "tactical_card",
                "short_term",
            ],
        }
    }

    fn recognizes(self, key: &str) -> bool {
        let key = key.trim().to_ascii_lowercase().replace('-', "_");
        match self {
            Self::ShortTerm => {
                matches!(key.as_str(), "tos1" | "tos_1" | "short_term" | "tactical")
                    || key.starts_with("short_term_")
                    || key.starts_with("tactical_")
                    || key.starts_with("tos_")
            }
            Self::LongTerm => {
                matches!(key.as_str(), "vos1" | "vos_1" | "long_term" | "value")
                    || key.starts_with("long_term_")
                    || key.starts_with("value_")
                    || key.starts_with("vos_")
            }
        }
    }

    /// A dedicated endpoint identifies its desk even for old, untagged cards. An embedded
    /// recommendation, in contrast, must identify itself or be in a named desk envelope.
    pub(crate) fn project(self, raw: &Value, symbol: &str, trusted_source: bool) -> Option<Value> {
        let obj = raw.as_object()?;
        if let Some(s) = obj.get("symbol") {
            if !symbols_equal(s.as_str()?, symbol) {
                return None;
            }
        }
        let other = match self {
            Self::ShortTerm => Self::LongTerm,
            Self::LongTerm => Self::ShortTerm,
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
                if other.recognizes(tag) {
                    return None;
                }
                identified |= self.recognizes(tag);
            }
        }
        let keys: &[&str] = match self {
            Self::ShortTerm => &["tos1", "tos_1", "tos_card", "tactical_card", "tactical"],
            Self::LongTerm => &[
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
                return self.project(child, symbol, true);
            }
        }
        for key in ["decision_card", "card", "data", "result"] {
            if let Some(child) = obj.get(key).filter(|v| v.is_object()) {
                return self.project(child, symbol, identified);
            }
        }
        // Do not reuse a combined top-level verdict when only the other desk matched.
        if !identified
            || self
                .opposite()
                .iter()
                .any(|k| obj.get(*k).is_some_and(Value::is_object))
        {
            return None;
        }
        let mut card = raw.clone();
        self.clean(&mut card);
        Some(card)
    }

    /// Keep scalar metric values (including a field literally named "value") but never
    /// forward a nested decision for the other desk, even in arrays of supporting evidence.
    pub(crate) fn clean(self, node: &mut Value) {
        match node {
            Value::Array(items) => {
                for child in items.iter_mut() {
                    self.clean(child);
                }
                items.retain(|item| !item.is_null());
            }
            Value::Object(map) => {
                let opposite = match self {
                    Self::ShortTerm => Self::LongTerm,
                    Self::LongTerm => Self::ShortTerm,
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
                .any(|tag| opposite.recognizes(tag))
                {
                    *node = Value::Null;
                    return;
                }
                map.retain(|key, child| {
                    if key == "value" && !child.is_object() && !child.is_array() {
                        return true;
                    }
                    if !self.same_desk_field(key) {
                        return false;
                    }
                    self.clean(child);
                    !child.is_null()
                });
            }
            _ => {}
        }
    }

    pub(crate) fn scope_pack(self, symbol: &str, pack: &mut GroundTruthPackProto) {
        if self == Self::LongTerm {
            pack.hydrated_options.clear();
        }
        pack.decision_card_json = self.embedded(&pack.decision_card_json, symbol);
        pack.numeric_ground_truth
            .retain(|k, _| self.same_desk_field(k));
    }

    pub(crate) fn same_desk_field(self, field: &str) -> bool {
        let lower = field.to_ascii_lowercase().replace('-', "_");
        !lower.split('.').any(|k| {
            self.opposite().iter().any(|&prefix| {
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
            ) || match self {
                Self::ShortTerm => matches!(
                    k,
                    "valuation" | "fair_value_base" | "margin_of_safety_pct" | "intrinsic_value"
                ),
                Self::LongTerm => matches!(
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

    fn embedded(self, text: &str, symbol: &str) -> String {
        let Ok(raw) = serde_json::from_str::<Value>(text) else {
            return String::new();
        };
        // Causal replay supplies observations, not decisions. Keep its schema and cutoffs.
        if let Some(obj) = raw.as_object() {
            if obj
                .get("symbol")
                .is_some_and(|s| !s.as_str().is_some_and(|s| symbols_equal(s, symbol)))
            {
                return String::new();
            }
            if obj.contains_key("bars_count") && obj.contains_key("metrics") {
                let mut metrics = obj
                    .get("metrics")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                metrics.retain(|k, v| self.same_desk_field(k) && v.is_number());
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
                return Value::Object(data).to_string();
            }
        }
        self.project(&raw, symbol, false)
            .map(|v| v.to_string())
            .unwrap_or_default()
    }

    /// Called only for risk-increasing orders, after the existing execution checks.
    /// A method can veto an entry, never authorize it or prevent a protective exit.
    pub(crate) fn entry_veto(
        self,
        order: &OrderIntent,
        entry: FixedDecimal,
        min_rr: FixedDecimal,
        ctx: &RiskEvalContext<'_>,
    ) -> Option<(&'static str, &'static str)> {
        match self {
            Self::ShortTerm => {
                // One quoted spread is an explicit round-trip friction stress, not a fill forecast.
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
                    return Some(("TACTICAL_NET_PAYOFF", "Reward after a round-trip spread does not cover the configured risk multiple"));
                }
            }
            Self::LongTerm if order.side == OrderSide::Buy => {
                let root = crate::risk::symbol_underlying_root(&order.symbol);
                let aliases = symbol_aliases(&root);
                let raw = aliases.iter().find_map(|k| ctx.desk_cards?.get(k));
                let embedded = aliases.iter().find_map(|k| {
                    let pack = ctx.ground_truth?.get(k)?;
                    let doc: Value = serde_json::from_str(&pack.decision_card_json).ok()?;
                    self.project(&doc, &root, false)
                });
                let Some(card) = raw
                    .map(|v| self.project(v, &root, true))
                    .unwrap_or(embedded)
                else {
                    // Unconnected research runs cannot certify a live entry. Do not let a
                    // conflicting response degrade into an anonymous price-only card.
                    if raw.is_none() && !ctx.is_live {
                        return None;
                    }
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
                // An order can describe itself as a fund. Only the independent desk may
                // establish that the instrument does not use company valuation multiples.
                let fund = order.asset_type == AssetType::Etf
                    && ["kind", "asset_type"].iter().any(|key| {
                        card.get(key)
                            .and_then(Value::as_str)
                            .is_some_and(|s| s.eq_ignore_ascii_case("etf"))
                    });
                if ctx.is_live
                    && !has_margin
                    && !fund
                    && card.get("verdict").and_then(Value::as_str) != Some("CORE")
                {
                    return Some((
                        "LONG_TERM_MARGIN_OF_SAFETY",
                        "Live company entries require a positive margin of safety",
                    ));
                }
                if ctx.is_live && order.asset_type == AssetType::Option {
                    // A near-term expiry cannot express the multi-quarter ownership mandate.
                    let today = ctx
                        .now_utc
                        .with_timezone(&chrono_tz::America::New_York)
                        .date_naive();
                    let expiry = crate::broker::alpaca::parse_occ_option_symbol_full(&order.symbol)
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
            }
            _ => {}
        }
        None
    }
}

pub(crate) async fn fetch_card(
    client: &QuantVibeClient,
    slug: &str,
    symbol: &str,
) -> Result<Value, QuantVibeClientError> {
    match Mandate::from_slug(slug) {
        Some(Mandate::ShortTerm) => client.get_tactical_card(symbol).await,
        Some(Mandate::LongTerm) => client.get_desk_card(symbol).await,
        None if slug.contains("tactical") => match client.get_tactical_card(symbol).await {
            Err(QuantVibeClientError::HttpStatus { status: 404, .. }) => {
                client.get_desk_card(symbol).await
            }
            result => result,
        },
        None => client.get_desk_card(symbol).await,
    }
}

/// Keep raw snapshots for grounding, sector and inverse-exposure controls. Give every adapter,
/// including retries and external integrations, a separate view of the same decision inputs.
pub(crate) fn decision_view(ctx: &CycleContext) -> Cow<'_, CycleContext> {
    let Some(desk) = Mandate::from_slug(&ctx.template.slug) else {
        return Cow::Borrowed(ctx);
    };
    let mut view = ctx.clone();
    view.desk_cards.retain(|symbol, card| {
        if let Some(selected) = desk.project(card, symbol, true) {
            *card = selected;
            true
        } else {
            false
        }
    });
    for (symbol, pack) in &mut view.ground_truth {
        desk.scope_pack(symbol, pack);
    }
    for quote in view.quotes.values_mut() {
        desk.clean(quote);
    }
    // A bound strategy can nominate a symbol, not transfer its rating or timing thesis.
    for item in view.strategy_pool_items.drain(..) {
        let sym = canonicalize_symbol(&item.symbol);
        if !sym.is_empty() && !view.watched_symbols.contains(&sym) {
            view.watched_symbols.push(sym);
        }
    }
    if desk == Mandate::LongTerm {
        // Keep actual restrictions, not the overnight direction or near-term contract list.
        view.market_cycle = None;
        view.option_chains.clear();
    }
    view.template
        .required_mcp_tools
        .retain(|tool| desk.permits_tool(tool));
    Cow::Owned(view)
}

pub(crate) fn productivity(
    ctx: &CycleContext,
    cap: Option<&Result<InvestedCapitalCapState, String>>,
    funds: &EffectiveBuyFundsSummary,
) -> String {
    let Some(desk) = Mandate::from_slug(&ctx.template.slug) else {
        return capital_productivity_prompt_banner(cap, funds);
    };
    let benchmark = &ctx.benchmark_symbol;
    let shared = format!("Benchmark: {benchmark} total return over identical sessions. Seek positive excess return after spread, slippage, fees, financing and turnover, also under doubled costs. Never increase risk to catch up. Treat analogs, committee conviction and regime scores as context, NOT calibrated probabilities. Rank candidates only under the active horizon, never by a pooled vote. Disclose missing inputs; without independent support for net edge, HOLD. Preserve all session, cap, forced reduction and exit controls.");
    match desk {
        Mandate::ShortTerm => format!("TACTICAL ONLY — assess setup, liquidity, invalidation and time stop. Stress reward minus one quoted spread against risk plus one spread at the configured multiple. {shared}"),
        Mandate::LongTerm => format!("MULTI-QUARTER ONLY — compare quality, reinvestment economics, downside and valuation with passive ownership. No rotation for short price moves or idle-cash pressure. Re-underwrite on new business evidence; require a material net advantage before switching. {shared}"),
    }
}

#[cfg(test)]
mod tests;
