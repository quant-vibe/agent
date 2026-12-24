// SPDX-License-Identifier: Apache-2.0
// Copyright (c) QuantVibe Contributors.

//! Fail-closed AWS Cedar guardrails powered by `omni-policy` (`features = ["agent", "trading"]`).
//!
//! Enforces:
//! - `Agent` pack: strict read-only MCP tool invocation allowlist (`Agent::Action::"InvokeTool"`),
//!   outbound upload host egress allowlist (`Agent::Action::"NetworkEgress"`), and approval gates.
//! - `Trading` pack: live kill switch, paper-only fence, order notional cap, positive quantity,
//!   canonical symbol allowlist, cross-account cancel isolation, and `@require_approval` gating.

use crate::config::{AgentConfig, ExecutionEnv};
use crate::decimal::{FixedDecimal, NANOS_PER_UNIT};
use crate::risk::{AssetType, OrderIntent, PositionIntentKind};
use crate::symbols::canonicalize_symbol;
use omni_policy::packs::agent::{
    AgentActionContext, AgentPolicyEngine, AgentPrincipal, AgentTool, AgentWorkspace,
};
use omni_policy::packs::trading::{
    TradingAccount, TradingAgent, TradingBroker, TradingOrder, TradingPolicyEngine,
    TradingStrategy, TradingSymbol,
};
use omni_policy::PolicyDecision;
use std::sync::OnceLock;

/// Canonical allowlist of read-only tools exposed by the local MCP server.
pub const READONLY_MCP_TOOLS: &[&str] = &[
    "quantvibe_get_quotes",
    "quantvibe_get_candlestick",
    "quantvibe_discover_opportunities",
    "quantvibe_get_options_chain",
    "quantvibe_get_ground_truth",
    "quantvibe_get_desk_card",
    "quantvibe_get_tactical_card",
    "quantvibe_get_agent_watchlist",
    "quantvibe_get_agent_focus",
    "quantvibe_get_template",
];

const MCP_TOOL_POLICY: &str = r#"
permit(
    principal is Agent::Agent,
    action == Agent::Action::"InvokeTool",
    resource is Agent::Tool
) when {
    principal.allowed_tools.contains(resource.name)
};

permit(
    principal is Agent::Agent,
    action == Agent::Action::"NetworkEgress",
    resource is Agent::Workspace
);
"#;

const TRADING_BASELINE_PERMIT: &str = "permit(principal, action, resource);";
const CENTS_PER_UNIT: i128 = 100;
const NANOS_PER_MICRO: i128 = NANOS_PER_UNIT / 1_000_000;
const DEFAULT_TENANT: &str = "byoa";
const DEFAULT_WORKSPACE: &str = "quantvibe-agent";

static AGENT_ENGINE: OnceLock<Result<AgentPolicyEngine, String>> = OnceLock::new();
static TRADING_ENGINE: OnceLock<Result<TradingPolicyEngine, String>> = OnceLock::new();

fn agent_engine() -> Result<&'static AgentPolicyEngine, String> {
    match AGENT_ENGINE
        .get_or_init(|| AgentPolicyEngine::new(MCP_TOOL_POLICY).map_err(|e| e.to_string()))
    {
        Ok(engine) => Ok(engine),
        Err(msg) => Err(format!(
            "omni-policy agent engine init failed (fail-closed): {msg}"
        )),
    }
}

fn trading_engine() -> Result<&'static TradingPolicyEngine, String> {
    match TRADING_ENGINE.get_or_init(|| {
        TradingPolicyEngine::new(TRADING_BASELINE_PERMIT).map_err(|e| e.to_string())
    }) {
        Ok(engine) => Ok(engine),
        Err(msg) => Err(format!(
            "omni-policy trading engine init failed (fail-closed): {msg}"
        )),
    }
}

/// Authorizes an MCP `tools/call` invocation fail-closed against `allowed_tools` via `omni-policy`.
pub fn authorize_mcp_tool_call(
    agent_id: &str,
    tool_name: &str,
    allowed_tools: &[&str],
    requires_approval: bool,
    human_approved: bool,
) -> Result<PolicyDecision, String> {
    let engine = agent_engine()?;
    let principal = AgentPrincipal::new(
        non_empty_or(agent_id, "mcp-agent"),
        DEFAULT_TENANT,
        DEFAULT_WORKSPACE,
    )
    .map_err(|e| format!("invalid agent principal: {e}"))?
    .with_allowed_tools(allowed_tools.iter().copied());
    let tool = AgentTool::new(tool_name, DEFAULT_TENANT, DEFAULT_WORKSPACE, tool_name)
        .map_err(|e| format!("invalid MCP tool name `{tool_name}`: {e}"))?
        .with_requires_approval(requires_approval);
    let decision = engine
        .authorize_invoke_tool(
            &principal,
            &tool,
            AgentActionContext {
                requires_approval,
                human_approved,
            },
        )
        .map_err(|e| format!("omni-policy MCP tool check failed: {e}"))?;
    if decision.is_allowed() {
        Ok(decision)
    } else if decision.require_approval {
        Err(format!(
            "MCP tool `{tool_name}` requires human approval: {}",
            decision.approval_reasons.join("; ")
        ))
    } else {
        Err(format!(
            "MCP tool `{tool_name}` denied by omni-policy ({})",
            format_denial(&decision)
        ))
    }
}

/// Authorizes outbound host egress for BYOA agent uploads/calls fail-closed via `omni-policy`.
pub fn authorize_upload_egress(
    agent_id: &str,
    destination_host: &str,
    allowed_hosts: &[String],
) -> Result<PolicyDecision, String> {
    let engine = agent_engine()?;
    let host = destination_host.trim().to_ascii_lowercase();
    let normalized_allow: Vec<String> = allowed_hosts
        .iter()
        .map(|h| h.trim().to_ascii_lowercase())
        .filter(|h| !h.is_empty())
        .collect();
    let principal = AgentPrincipal::new(
        non_empty_or(agent_id, "byoa-agent"),
        DEFAULT_TENANT,
        DEFAULT_WORKSPACE,
    )
    .map_err(|e| format!("invalid agent principal: {e}"))?
    .with_network_enabled(true);
    let workspace = AgentWorkspace::new(DEFAULT_WORKSPACE, DEFAULT_TENANT)
        .map_err(|e| format!("invalid workspace: {e}"))?
        .with_allowed_egress_hosts(normalized_allow);
    let decision = engine
        .authorize_network_egress(
            &principal,
            &workspace,
            &host,
            None,
            AgentActionContext::default(),
        )
        .map_err(|e| format!("omni-policy egress check failed: {e}"))?;
    if decision.is_allowed() {
        Ok(decision)
    } else {
        Err(format!(
            "outbound host `{host}` denied by omni-policy ({})",
            format_denial(&decision)
        ))
    }
}

fn resolve_max_order_notional_usd(
    config: &AgentConfig,
    is_live: bool,
) -> Result<Option<f64>, String> {
    let mut resolved = config.risk_overrides.max_order_notional_usd;
    if resolved.is_none() {
        let tpl = if let Some(ref path) = config.strategy_file {
            let raw = std::fs::read_to_string(path).map_err(|e| {
                format!("failed to read strategy_file `{path}` for notional cap resolution: {e}")
            })?;
            Some(crate::templates::parse_template_markdown(&raw).map_err(|e| {
                format!("failed to parse strategy_file `{path}` for notional cap resolution: {e}")
            })?)
        } else {
            crate::templates::get_bundled_template(&config.normalized_template_slug())
        };
        if let Some(tpl) = tpl {
            let rp = crate::risk::RiskPolicy::from_template_and_overrides_with_env(
                &tpl.risk_profile,
                &config.risk_overrides,
                is_live,
            )
            .map_err(|e| format!("failed to resolve template risk policy for notional cap: {e}"))?;
            resolved = rp.max_order_notional_usd.map(|d| d.to_f64());
        }
    }
    if let Some(daily) = config.risk_overrides.max_daily_gross_notional_usd {
        if daily.is_finite() && daily > 0.0 {
            resolved = Some(match resolved {
                Some(cur) if cur.is_finite() && cur > 0.0 => cur.min(daily),
                Some(cur) => cur,
                None => daily,
            });
        } else {
            resolved = Some(0.0);
        }
    }
    Ok(resolved)
}

fn compute_order_notional_cents(
    order: &OrderIntent,
    price: Option<FixedDecimal>,
    fail_closed_when_missing: bool,
) -> i64 {
    let multiplier: i128 = match order.asset_type {
        AssetType::Option => 100,
        _ => 1,
    };
    match price {
        Some(p) if p.scaled_nanos() > 0 && order.quantity.scaled_nanos() > 0 => {
            let num = order
                .quantity
                .scaled_nanos()
                .saturating_mul(p.scaled_nanos())
                .saturating_mul(multiplier)
                .saturating_mul(CENTS_PER_UNIT);
            let denom = NANOS_PER_UNIT.saturating_mul(NANOS_PER_UNIT);
            i64::try_from(num.saturating_add(denom - 1) / denom).unwrap_or(i64::MAX)
        }
        _ if order.quantity.scaled_nanos() > 0 => {
            if fail_closed_when_missing {
                i64::MAX
            } else {
                1
            }
        }
        _ => 0,
    }
}

fn compute_order_qty_micros(order: &OrderIntent) -> i64 {
    if order.quantity.scaled_nanos() > 0 {
        i64::try_from(
            order
                .quantity
                .scaled_nanos()
                .saturating_add(NANOS_PER_MICRO - 1)
                / NANOS_PER_MICRO,
        )
        .unwrap_or(i64::MAX)
    } else {
        0
    }
}

/// Authorizes a broker order submission immediately prior to `broker.submit_order()` via
/// `omni-policy` `TradingPolicyEngine` (fail-closed kill switch, paper fence, notional/qty caps,
/// configured-symbol allowlist, and optional human approval threshold).
pub fn authorize_broker_order(
    config: &AgentConfig,
    order: &OrderIntent,
    spot: Option<FixedDecimal>,
    kill_switch_active: bool,
    risk_reducing: bool,
    human_approved: bool,
) -> Result<PolicyDecision, String> {
    if kill_switch_active && !(config.kill_switch_allow_risk_reducing && risk_reducing) {
        return Err("order denied by omni-policy (kill_switch_active)".to_string());
    }
    let engine = trading_engine()?;
    let account_id = non_empty_or(&config.agent_id, "byoa-account");
    let broker_id = config
        .broker
        .as_ref()
        .map(|b| b.as_str())
        .unwrap_or("alpaca");
    let is_live = config.execution_env == ExecutionEnv::Live;
    let paper_only = config.execution_env == ExecutionEnv::Paper || config.alpaca_paper;
    let live_confirmed = config.confirm_live_trading
        || std::env::var("QUANTVIBE_CONFIRM_LIVE_TRADING")
            .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
            .unwrap_or(false);
    let live_enabled = is_live && !paper_only && live_confirmed;

    let resolved_cap_usd = if risk_reducing {
        None
    } else {
        resolve_max_order_notional_usd(config, is_live)
            .map_err(|e| format!("order denied by omni-policy ({e})"))?
    };

    let price = order.limit_price.or(order.stop_price).or(spot);
    let notional_cents =
        compute_order_notional_cents(order, price, !risk_reducing && resolved_cap_usd.is_some());
    let max_notional_cents = if risk_reducing {
        i64::MAX
    } else if let Some(cap) = resolved_cap_usd {
        if cap.is_finite() && cap > 0.0 {
            (cap * 100.0).floor() as i64
        } else {
            0
        }
    } else {
        i64::MAX
    };
    let qty_micros = compute_order_qty_micros(order);

    let sym = canonicalize_symbol(&order.symbol);
    let mut account = TradingAccount::new(account_id, DEFAULT_TENANT)
        .map_err(|e| format!("invalid trading account: {e}"))?
        .with_live_mode(is_live, live_enabled, paper_only)
        .with_risk_caps(max_notional_cents, i64::MAX, i64::MAX, i64::MAX);
    if !risk_reducing && config.manage_only_configured_symbols {
        let allowed: Vec<String> = config
            .symbols
            .iter()
            .map(|s| canonicalize_symbol(s))
            .filter(|s| !s.is_empty())
            .collect();
        if allowed.is_empty() {
            return Err(
                "order denied by omni-policy (omni_policy_builtin_trading_symbol_allowlist: manage_only_configured_symbols=true with empty symbols)"
                    .to_string(),
            );
        }
        account = account.with_allowed_symbols(allowed);
    }
    let strategy = TradingStrategy::new(non_empty_or(&config.template_slug, "default"), account_id)
        .map_err(|e| format!("invalid strategy: {e}"))?
        .with_caps(max_notional_cents, i64::MAX)
        .with_live_mode(paper_only, live_enabled);
    let broker = TradingBroker::new(broker_id, account_id)
        .map_err(|e| format!("invalid broker: {e}"))?
        .with_live_mode(is_live, live_enabled);
    let agent = TradingAgent::new(account_id, DEFAULT_TENANT, account_id)
        .map_err(|e| format!("invalid trading agent: {e}"))?
        .with_live_allowed(live_enabled);
    let symbol = TradingSymbol::new(&sym).map_err(|e| format!("invalid symbol `{sym}`: {e}"))?;
    let cedar_order = TradingOrder::new(
        non_empty_or(&order.client_order_id, "order"),
        account_id,
        non_empty_or(&config.template_slug, "default"),
        broker_id,
        &sym,
        is_live,
        notional_cents,
        qty_micros,
        0,
    )
    .map_err(|e| format!("invalid trading order: {e}"))?;

    let decision = engine
        .authorize_submit_order(
            &agent,
            &cedar_order,
            &account,
            &strategy,
            &broker,
            &symbol,
            human_approved,
        )
        .map_err(|e| format!("omni-policy order check failed: {e}"))?;
    if decision.is_allowed() {
        Ok(decision)
    } else if decision.require_approval {
        Err(format!(
            "order requires human approval: {}",
            decision.approval_reasons.join("; ")
        ))
    } else {
        Err(format!(
            "order denied by omni-policy ({})",
            format_denial(&decision)
        ))
    }
}

/// Authorizes a protective exit order submission (TP/SL/OCO) fail-closed via `omni-policy`
/// `TradingPolicyEngine` for callers without a full [`AgentConfig`] (`exit_manager` /
/// `exit_oco_upgrade`). Enforces live/paper environment parity, rejects explicit opening
/// `position_intent`s, validates canonical symbol & identifier hygiene, and requires strictly
/// positive quantity.
pub fn authorize_protective_exit(
    is_live: bool,
    broker_is_live: bool,
    order: &crate::risk::OrderIntent,
    spot: Option<crate::decimal::FixedDecimal>,
) -> Result<(), String> {
    if is_live != broker_is_live {
        return Err(format!(
            "protective exit denied by omni-policy (environment mismatch: is_live={is_live}, broker_is_live={broker_is_live})"
        ));
    }
    if matches!(
        order.position_intent,
        Some(PositionIntentKind::BuyToOpen | PositionIntentKind::SellToOpen)
    ) {
        return Err(format!(
            "protective exit denied by omni-policy (opening position_intent {:?} is forbidden on protective exits)",
            order.position_intent
        ));
    }
    let engine = trading_engine()?;
    let account_id = "protective-exit";
    let broker_id = if broker_is_live { "live" } else { "paper" };
    let paper_only = !is_live;
    let live_enabled = is_live && broker_is_live;
    let price = order.limit_price.or(order.stop_price).or(spot);
    let notional_cents = compute_order_notional_cents(order, price, false);
    let qty_micros = compute_order_qty_micros(order);

    let sym = canonicalize_symbol(&order.symbol);
    let account = TradingAccount::new(account_id, DEFAULT_TENANT)
        .map_err(|e| format!("invalid trading account: {e}"))?
        .with_live_mode(is_live, live_enabled, paper_only)
        .with_risk_caps(i64::MAX, i64::MAX, i64::MAX, i64::MAX);
    let strategy = TradingStrategy::new("protective-exit", account_id)
        .map_err(|e| format!("invalid strategy: {e}"))?
        .with_caps(i64::MAX, i64::MAX)
        .with_live_mode(paper_only, live_enabled);
    let broker = TradingBroker::new(broker_id, account_id)
        .map_err(|e| format!("invalid broker: {e}"))?
        .with_live_mode(broker_is_live, live_enabled);
    let agent = TradingAgent::new("exit-manager", DEFAULT_TENANT, account_id)
        .map_err(|e| format!("invalid trading agent: {e}"))?
        .with_live_allowed(live_enabled);
    let symbol = TradingSymbol::new(&sym).map_err(|e| format!("invalid symbol `{sym}`: {e}"))?;
    let cedar_order = TradingOrder::new(
        non_empty_or(&order.client_order_id, "exit-order"),
        account_id,
        "protective-exit",
        broker_id,
        &sym,
        is_live,
        notional_cents,
        qty_micros,
        0,
    )
    .map_err(|e| format!("invalid protective exit order: {e}"))?;

    let decision = engine
        .authorize_submit_order(
            &agent,
            &cedar_order,
            &account,
            &strategy,
            &broker,
            &symbol,
            true,
        )
        .map_err(|e| format!("omni-policy protective exit check failed: {e}"))?;
    if decision.is_allowed() {
        Ok(())
    } else if decision.require_approval {
        Err(format!(
            "protective exit requires human approval: {}",
            decision.approval_reasons.join("; ")
        ))
    } else {
        Err(format!(
            "protective exit denied by omni-policy ({})",
            format_denial(&decision)
        ))
    }
}

/// Authorizes a broker cancel request enforcing cross-account isolation via `omni-policy`.
pub fn authorize_broker_cancel(
    caller_account_id: &str,
    order_account_id: &str,
    broker_id: &str,
    order_id: &str,
    is_live: bool,
    live_enabled: bool,
) -> Result<PolicyDecision, String> {
    let engine = trading_engine()?;
    let paper_only = !is_live;
    let account = TradingAccount::new(order_account_id, DEFAULT_TENANT)
        .map_err(|e| e.to_string())?
        .with_live_mode(is_live, live_enabled, paper_only);
    let strategy = TradingStrategy::new("default", order_account_id)
        .map_err(|e| e.to_string())?
        .with_live_mode(paper_only, live_enabled);
    let broker = TradingBroker::new(broker_id, order_account_id)
        .map_err(|e| e.to_string())?
        .with_live_mode(is_live, live_enabled);
    let agent = TradingAgent::new("byoa-agent", DEFAULT_TENANT, caller_account_id)
        .map_err(|e| e.to_string())?
        .with_live_allowed(live_enabled);
    let symbol = TradingSymbol::new("CANCEL").map_err(|e| e.to_string())?;
    let order = TradingOrder::new(
        order_id,
        order_account_id,
        "default",
        broker_id,
        "CANCEL",
        is_live,
        1,
        1,
        0,
    )
    .map_err(|e| e.to_string())?;
    let decision = engine
        .authorize_cancel_order(&agent, &order, &account, &strategy, &broker, &symbol, false)
        .map_err(|e| e.to_string())?;
    if decision.is_allowed() {
        Ok(decision)
    } else {
        Err(format!(
            "cancel denied by omni-policy ({})",
            format_denial(&decision)
        ))
    }
}

fn non_empty_or<'a>(raw: &'a str, fallback: &'a str) -> &'a str {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| b.is_ascii_control()) {
        fallback
    } else {
        trimmed
    }
}

fn format_denial(decision: &PolicyDecision) -> String {
    if !decision.matched_forbids.is_empty() {
        decision.matched_forbids.join(", ")
    } else if !decision.errors.is_empty() {
        decision.errors.join("; ")
    } else {
        "implicit deny".to_string()
    }
}
