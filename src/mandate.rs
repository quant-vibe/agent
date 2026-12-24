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
        let parent_has_veto_or_mos = ["vetoes", "verdict", "margin_of_safety_pct"]
            .iter()
            .any(|k| obj.get(*k).is_some_and(|v| !v.is_null()));
        let parent_has_decision =
            parent_has_veto_or_mos || obj.get("action").is_some_and(|v| !v.is_null());
        let has_opposite_envelope = self
            .opposite()
            .iter()
            .any(|k| obj.get(*k).is_some_and(Value::is_object));
        for key in keys {
            if matches!(*key, "value" | "tactical")
                && (parent_has_veto_or_mos
                    || (parent_has_decision && (identified || !has_opposite_envelope)))
            {
                continue;
            }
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
        if !identified || has_opposite_envelope {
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
            Self::LongTerm if order.side == OrderSide::Sell => {
                return Some((
                    "LONG_TERM_SHORT_DISALLOWED",
                    "Long-term ownership mandate prohibits opening short positions",
                ));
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
                    // Intentional unconnected-research exception: offline/paper runs without any
                    // desk card for the symbol cannot certify a live entry, so they pass only when
                    // `!ctx.is_live` and no conflicting card was returned. If a card *was* present
                    // (`raw.is_some()`) and failed projection, or if `ctx.is_live`, fail closed.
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
                            let norm = s.trim().to_ascii_uppercase().replace(['-', ' '], "_");
                            matches!(
                                norm.as_str(),
                                "TOO_HARD"
                                    | "AVOID"
                                    | "REJECT"
                                    | "EXIT"
                                    | "SELL"
                                    | "STRONG_SELL"
                                    | "OVERVALUED"
                                    | "TRIM"
                                    | "REDUCE"
                                    | "SHORT"
                                    | "UNDERPERFORM"
                            )
                        })
                    })
                {
                    return Some((
                        "LONG_TERM_DESK_VETO",
                        "Resolve the value desk's adverse evidence before adding exposure",
                    ));
                }
                const MAX_CARD_AGE_DAYS: i64 = 120;
                for ts_key in ["as_of_utc", "updated_at_utc"] {
                    let ts_val = card
                        .get(ts_key)
                        .or_else(|| raw.and_then(|r| r.get(ts_key)))
                        .filter(|v| !v.is_null());
                    if let Some(val) = ts_val {
                        let Some(raw_ts) = val.as_str().map(str::trim).filter(|s| !s.is_empty())
                        else {
                            return Some((
                                "LONG_TERM_CARD_STALE",
                                "Long-term desk card timestamp is invalid",
                            ));
                        };
                        let parsed_ts = chrono::DateTime::parse_from_rfc3339(raw_ts)
                            .ok()
                            .map(|dt| dt.with_timezone(&chrono::Utc))
                            .or_else(|| {
                                chrono::NaiveDate::parse_from_str(raw_ts, "%Y-%m-%d")
                                    .ok()
                                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                                    .map(|ndt| ndt.and_utc())
                            });
                        let Some(ts_utc) = parsed_ts else {
                            return Some((
                                "LONG_TERM_CARD_STALE",
                                "Long-term desk card timestamp is invalid",
                            ));
                        };
                        if ctx.now_utc.signed_duration_since(ts_utc)
                            > chrono::Duration::days(MAX_CARD_AGE_DAYS)
                        {
                            return Some((
                                "LONG_TERM_CARD_STALE",
                                "Long-term desk card is older than 120 days; refresh underwriting before adding exposure",
                            ));
                        }
                    }
                }
                let mut has_margin = false;
                for margin in [
                    card.get("margin_of_safety_pct"),
                    card.pointer("/valuation/margin_of_safety_pct"),
                ]
                .into_iter()
                .flatten()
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
                // Normalize any `CORE` verdict (trimmed, case-insensitive), and do NOT bypass a
                // missing `margin_of_safety_pct` for `CORE` or any other verdict unless the desk
                // confirms the instrument is a fund/ETF. Enforced identically when a card is
                // present in paper or live mode.
                let _is_core_verdict = card
                    .get("verdict")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("CORE"));
                if !has_margin && !fund {
                    return Some((
                        "LONG_TERM_MARGIN_OF_SAFETY",
                        "Long-term company entries require a positive margin of safety",
                    ));
                }
                if order.asset_type == AssetType::Option {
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
                            "Long-term option contracts must span at least two quarters",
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
        None if slug.to_ascii_lowercase().contains("tactical") => {
            client.get_tactical_card(symbol).await
        }
        None => client.get_desk_card(symbol).await,
    }
}

#[cfg(test)]
mod audit_tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn fetch_card_matches_tactical_case_insensitively_without_404_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let paths = Arc::new(Mutex::new(Vec::<String>::new()));
        let paths_srv = Arc::clone(&paths);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let p = Arc::clone(&paths_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let p = Arc::clone(&p);
                        async move {
                            let path = req.uri().path().to_string();
                            p.lock().unwrap().push(path.clone());
                            let (code, body) = if path.contains("/tactical/cards/") {
                                (StatusCode::NOT_FOUND, r#"{"error":"missing"}"#)
                            } else {
                                (StatusCode::OK, r#"{"model":"VOS-1","action":"BUY"}"#)
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(code)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
                });
            }
        });
        let client = QuantVibeClient::new_with_policy(
            format!("http://127.0.0.1:{}", addr.port()),
            Some("qv_test_mandate_token".into()),
            crate::config::UploadPolicy::LocalOnly,
            &[],
        )
        .unwrap();
        let err = fetch_card(&client, "Custom-TACTICAL-Momentum", "AAPL")
            .await
            .unwrap_err();
        assert!(matches!(err, QuantVibeClientError::HttpStatus { status: 404, .. }));
        let seen = paths.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "must not fall back to value desk card on 404: {seen:?}");
        assert!(seen[0].contains("/tactical/cards/"));
        srv.abort();
    }

    #[test]
    fn mandate_project_and_entry_veto_hardening() {
        use crate::broker::LiveQuote;
        use crate::risk::{
            evaluate_for_mandate, AccountSnapshot, OrderType, PositionIntentKind, RiskPolicy,
        };
        use chrono::{TimeZone, Utc};
        use serde_json::json;
        use std::collections::BTreeMap;

        let fd = |s: &str| FixedDecimal::from_str_exact(s).unwrap();

        // project() does not descend into generic `value` when parent has veto/verdict/action/mos.
        let card_with_value_child = json!({
            "model": "VOS-1",
            "verdict": "AVOID",
            "vetoes": ["accounting"],
            "value": {"verdict": "BUY", "margin_of_safety_pct": 50.0}
        });
        let proj = Mandate::LongTerm
            .project(&card_with_value_child, "AAPL", true)
            .unwrap();
        assert_eq!(proj["verdict"], "AVOID");
        assert_eq!(proj["vetoes"], json!(["accounting"]));

        let now = Utc.with_ymd_and_hms(2026, 7, 1, 15, 0, 0).unwrap();
        let policy = RiskPolicy {
            allow_short: true,
            allow_options: true,
            require_bracket_on_entry: false,
            ..Default::default()
        };
        let snap = AccountSnapshot {
            equity_nav: fd("100000"),
            cash: fd("100000"),
            buying_power: fd("100000"),
            non_marginable_buying_power: Some(fd("100000")),
            last_equity: fd("100000"),
            account_status: "ACTIVE".into(),
            as_of_utc: now.to_rfc3339(),
            ..Default::default()
        };
        let spots = BTreeMap::from([("AAPL".into(), fd("100"))]);
        let quotes = BTreeMap::from([(
            "AAPL".into(),
            LiveQuote {
                symbol: "AAPL".into(),
                bid_price: Some(fd("99.95")),
                ask_price: Some(fd("100.05")),
                last_price: Some(fd("100")),
                timestamp_utc: Some(now.to_rfc3339()),
            },
        )]);
        let buy = OrderIntent {
            client_order_id: "cid-buy".into(),
            symbol: "AAPL".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: fd("1"),
            limit_price: Some(fd("100")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("day".into()),
            order_class: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "mandate audit test".into(),
        };
        let mut short = buy.clone();
        short.client_order_id = "cid-short".into();
        short.side = OrderSide::Sell;
        short.position_intent = Some(PositionIntentKind::SellToOpen);

        // LongTerm rejects opening Sell (short).
        let ctx_plain = RiskEvalContext {
            now_utc: now,
            live_quotes: &quotes,
            require_live_option_quotes: false,
            ..Default::default()
        };
        let r_short = evaluate_for_mandate(
            &policy,
            &snap,
            &spots,
            vec![short],
            &ctx_plain,
            Some(Mandate::LongTerm),
        );
        assert_eq!(r_short.rejected[0].code, "LONG_TERM_SHORT_DISALLOWED");

        // Expanded adverse verdicts.
        for verdict in [
            "STRONG_SELL",
            "OVERVALUED",
            "TRIM",
            "REDUCE",
            "SHORT",
            "UNDERPERFORM",
        ] {
            let cards = BTreeMap::from([(
                "AAPL".into(),
                json!({"model": "VOS-1", "verdict": verdict, "margin_of_safety_pct": 25.0}),
            )]);
            let ctx = RiskEvalContext {
                now_utc: now,
                live_quotes: &quotes,
                desk_cards: Some(&cards),
                ..Default::default()
            };
            let r = evaluate_for_mandate(
                &policy,
                &snap,
                &spots,
                vec![buy.clone()],
                &ctx,
                Some(Mandate::LongTerm),
            );
            assert_eq!(r.rejected[0].code, "LONG_TERM_DESK_VETO", "verdict {verdict}");
        }

        // Stale card (> 120 days) rejected.
        let stale_cards = BTreeMap::from([(
            "AAPL".into(),
            json!({"model": "VOS-1", "verdict": "BUY", "margin_of_safety_pct": 20.0, "as_of_utc": "2026-01-01T00:00:00Z"}),
        )]);
        let ctx_stale = RiskEvalContext {
            now_utc: now,
            live_quotes: &quotes,
            desk_cards: Some(&stale_cards),
            ..Default::default()
        };
        assert_eq!(
            evaluate_for_mandate(
                &policy,
                &snap,
                &spots,
                vec![buy.clone()],
                &ctx_stale,
                Some(Mandate::LongTerm)
            )
            .rejected[0]
                .code,
            "LONG_TERM_CARD_STALE"
        );

        // "core" / "CORE" does NOT bypass missing margin_of_safety_pct (even in paper mode).
        let core_cards = BTreeMap::from([(
            "AAPL".into(),
            json!({"model": "VOS-1", "verdict": " core ", "as_of_utc": now.to_rfc3339()}),
        )]);
        let ctx_core = RiskEvalContext {
            now_utc: now,
            live_quotes: &quotes,
            desk_cards: Some(&core_cards),
            is_live: false,
            ..Default::default()
        };
        assert_eq!(
            evaluate_for_mandate(
                &policy,
                &snap,
                &spots,
                vec![buy],
                &ctx_core,
                Some(Mandate::LongTerm)
            )
            .rejected[0]
                .code,
            "LONG_TERM_MARGIN_OF_SAFETY"
        );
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
