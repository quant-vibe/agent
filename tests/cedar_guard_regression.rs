// SPDX-License-Identifier: Apache-2.0
// Copyright (c) QuantVibe Contributors.

use quant_agent::cedar_guard::{
    authorize_broker_cancel, authorize_broker_order, authorize_mcp_tool_call,
    authorize_upload_egress, READONLY_MCP_TOOLS,
};
use quant_agent::config::{AgentConfig, ExecutionEnv};
use quant_agent::decimal::FixedDecimal;
use quant_agent::risk::{AssetType, OrderIntent, OrderSide, OrderType};

fn sample_intent(symbol: &str, qty: i64, limit: i64) -> OrderIntent {
    OrderIntent {
        client_order_id: "cid-1".to_string(),
        symbol: symbol.to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: FixedDecimal::from_i64(qty).unwrap(),
        limit_price: Some(FixedDecimal::from_i64(limit).unwrap()),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".to_string()),
        order_class: None,
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "regression test".to_string(),
    }
}

#[test]
fn cedar_guard_blocks_disallowed_mcp_tools_egress_and_unsafe_orders() {
    // 1. Agent pack: MCP read-only allowlist + approval gate
    assert!(authorize_mcp_tool_call(
        "a1",
        "quantvibe_get_quotes",
        READONLY_MCP_TOOLS,
        false,
        false
    )
    .is_ok());
    assert!(authorize_mcp_tool_call(
        "a1",
        "quantvibe_submit_order",
        READONLY_MCP_TOOLS,
        false,
        false
    )
    .is_err());
    assert!(authorize_mcp_tool_call(
        "a1",
        "quantvibe_get_quotes",
        READONLY_MCP_TOOLS,
        true,
        false
    )
    .is_err());
    assert!(
        authorize_mcp_tool_call("a1", "quantvibe_get_quotes", READONLY_MCP_TOOLS, true, true)
            .is_ok()
    );

    // 2. Agent pack: upload egress allowlist
    let allowed = vec!["api.example.com".to_string()];
    assert!(authorize_upload_egress("a1", "api.example.com", &allowed).is_ok());
    assert!(authorize_upload_egress("a1", "exfil.example.net", &allowed).is_err());

    // 3. Trading pack: live kill switch & paper-only fence
    let mut live_cfg = AgentConfig {
        agent_id: "agent-1".to_string(),
        execution_env: ExecutionEnv::Live,
        alpaca_paper: false,
        confirm_live_trading: false,
        manage_only_configured_symbols: true,
        symbols: vec!["AAPL".to_string()],
        ..AgentConfig::default()
    };
    live_cfg.risk_overrides.max_order_notional_usd = Some(5_000.0);

    let ok_order = sample_intent("AAPL", 10, 100);
    assert!(authorize_broker_order(&live_cfg, &ok_order, None, false, false, true).is_err());

    // Paper-only flag with Live execution_env rejected
    live_cfg.confirm_live_trading = true;
    live_cfg.alpaca_paper = true;
    assert!(authorize_broker_order(&live_cfg, &ok_order, None, false, false, true).is_err());

    // Unlocked live order within cap & allowlist permitted
    live_cfg.alpaca_paper = false;
    assert!(authorize_broker_order(&live_cfg, &ok_order, None, false, false, true).is_ok());

    // Kill switch blocks opening order, permits risk-reducing close when configured
    live_cfg.kill_switch_allow_risk_reducing = true;
    assert!(authorize_broker_order(&live_cfg, &ok_order, None, true, false, true).is_err());
    assert!(authorize_broker_order(&live_cfg, &ok_order, None, true, true, true).is_ok());

    // Exceeds notional cap rejected; unlisted symbol rejected
    let big_order = sample_intent("AAPL", 100, 100);
    assert!(authorize_broker_order(&live_cfg, &big_order, None, false, false, true).is_err());
    let unlisted = sample_intent("TSLA", 1, 100);
    assert!(authorize_broker_order(&live_cfg, &unlisted, None, false, false, true).is_err());

    // Zero quantity rejected fail-closed
    let zero = sample_intent("AAPL", 0, 100);
    assert!(authorize_broker_order(&live_cfg, &zero, None, false, false, true).is_err());

    // Cancel cross-account isolation
    assert!(authorize_broker_cancel("agent-1", "agent-1", "alpaca", "ord-1", true, false).is_ok());
    assert!(authorize_broker_cancel("agent-2", "agent-1", "alpaca", "ord-1", true, true).is_err());
}
