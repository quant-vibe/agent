use crate::mandate::Mandate;
use crate::quantvibe_client::QuantVibeClient;
use crate::templates::get_bundled_template;
use serde_json::{json, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Maximum accepted JSON-RPC line length on MCP stdio (1 MiB).
pub const MAX_MCP_LINE_BYTES: usize = 1024 * 1024;
const MAX_MCP_QUOTE_SYMBOLS: usize = 100;
const MAX_MCP_CATEGORIES: usize = 50;

pub const READ_ONLY_MCP_TOOLS: &[&str] = &[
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

pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "quantvibe_get_quotes",
            "description": "Read-only: Fetch latest quotes for one or more equity/ETF symbols.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbols": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Ticker symbols (e.g. [\"NVDA\", \"SPY\"])."
                    }
                },
                "required": ["symbols"]
            }
        }),
        json!({
            "name": "quantvibe_get_candlestick",
            "description": "Read-only: Fetch OHLCV candlestick & volume analysis for a symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": { "type": "string" },
                    "lookback_days": { "type": "integer", "description": "Lookback window in days (5..1000, default 120)" },
                    "recent_bars": { "type": "integer", "description": "Number of recent bars to return (5..40, default 20)" }
                },
                "required": ["symbol"]
            }
        }),
        json!({
            "name": "quantvibe_discover_opportunities",
            "description": "Read-only: Discover up to 50 multi-rank stock & ETF opportunities with deterministic quick summaries, customizable by strategy and focus categories.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "strategy": {
                        "type": "string",
                        "description": "Optional strategy lens (all, short_term_alpha, momentum, catalyst, tactical, value, etf_rotation)."
                    },
                    "categories": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional focus category IDs (e.g. [\"semiconductors_ai\", \"leveraged_inverse_etfs\"])."
                    },
                    "agent_id": {
                        "type": "string",
                        "description": "Optional AI trader agent_id to apply saved focus categories & anti-crowding diversity."
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Max picks to return (1..100, default 50)."
                    }
                }
            }
        }),
        json!({
            "name": "quantvibe_get_options_chain",
            "description": "Read-only: Fetch options chain quotes and expirations for a symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": { "type": "string" },
                    "expiration": { "type": "string", "description": "Optional YYYY-MM-DD expiration date" }
                },
                "required": ["symbol"]
            }
        }),
        json!({
            "name": "quantvibe_get_ground_truth",
            "description": "Read-only: Fetch signed GroundTruthPack numerical snapshot for Dexter <= 1.0% grounding.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": { "type": "string" }
                },
                "required": ["symbol"]
            }
        }),
        json!({
            "name": "quantvibe_get_desk_card",
            "description": "Read-only: Fetch VOS-1 / TOS-1 deterministic desk decision card for a symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": { "type": "string" }
                },
                "required": ["symbol"]
            }
        }),
        json!({
            "name": "quantvibe_get_tactical_card",
            "description": "Read-only: Fetch deterministic TOS-1 tactical decision card for a symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": { "type": "string" }
                },
                "required": ["symbol"]
            }
        }),
        json!({
            "name": "quantvibe_get_agent_watchlist",
            "description": "Read-only: Fetch user-assigned watchlist symbols for an AI trader (analyzed on top of ranked discovery).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent_id": { "type": "string", "description": "Target AI trader agent_id (e.g. ag_live-personal)." }
                },
                "required": ["agent_id"]
            }
        }),
        json!({
            "name": "quantvibe_get_agent_focus",
            "description": "Read-only: Fetch an AI trader's saved discovery focus categories and strategy lens.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent_id": { "type": "string", "description": "Target AI trader agent_id (e.g. ag_live-personal)." }
                },
                "required": ["agent_id"]
            }
        }),
        json!({
            "name": "quantvibe_get_template",
            "description": "Read-only: Fetch a strategy template by slug (falls back to bundled public templates).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "slug": { "type": "string" }
                },
                "required": ["slug"]
            }
        }),
    ]
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    })
}

fn jsonrpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into()
        }
    })
}

fn tool_ok(payload: Value) -> Value {
    let text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{
            "type": "text",
            "text": text
        }],
        "isError": false
    })
}

fn scoped_card_result(desk: Option<Mandate>, card: &Value, symbol: &str) -> Value {
    match desk {
        None => tool_ok(card.clone()),
        Some(m) => m.project(card, symbol, true).map(tool_ok)
            .unwrap_or_else(|| tool_err("Card outside trader mandate")),
    }
}

fn tool_err(message: impl Into<String>) -> Value {
    let safe = crate::dlp::redact_secrets(&message.into(), &[]);
    json!({
        "content": [{
            "type": "text",
            "text": safe
        }],
        "isError": true
    })
}

fn require_non_empty_arg<'a>(args: &'a Value, key: &str) -> Result<&'a str, (i64, String)> {
    let Some(raw) = args.get(key).and_then(Value::as_str) else {
        return Err((-32602, format!("{key} is required")));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err((-32602, format!("{key} must be non-empty without control chars")));
    }
    Ok(trimmed)
}

fn resolve_scoped_agent_id<'a>(
    requested: Option<&'a str>,
    client: &'a QuantVibeClient,
    desk: Option<Mandate>,
) -> Result<Option<&'a str>, (i64, String)> {
    if let Some(req) = requested {
        if req.chars().any(char::is_control) {
            return Err((
                -32602,
                "agent_id must not contain control chars".to_string(),
            ));
        }
    }
    let req_trimmed = requested.map(str::trim).filter(|s| !s.is_empty());
    if desk.is_some() {
        let Some(own) = client.agent_id() else {
            return Err((
                -32601,
                "scoped MCP server missing pinned agent_id".to_string(),
            ));
        };
        if let Some(req) = req_trimmed {
            if req != own {
                return Err((
                    -32601,
                    "agent_id must match the configured trader agent_id".to_string(),
                ));
            }
        }
        Ok(Some(own))
    } else {
        Ok(req_trimmed)
    }
}

/// Handles a single JSON-RPC 2.0 MCP request against a strictly read-only `QuantVibeClient`.
/// Returns `None` for notifications (requests with no `id` or `notifications/*`).
pub async fn handle_jsonrpc_request(req: Value, client: &QuantVibeClient) -> Option<Value> {
    handle_scoped_request(req, client, None).await
}

pub(crate) async fn handle_scoped_request(
    req: Value, client: &QuantVibeClient, desk: Option<Mandate>,
) -> Option<Value> {
    let id = req.get("id").cloned();
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return id.map(|req_id| jsonrpc_error(req_id, -32600, "Invalid Request: missing method"));
    };

    // Notifications require no response per JSON-RPC 2.0 & MCP spec.
    if method.starts_with("notifications/") || id.is_none() {
        return None;
    }
    let req_id = id.unwrap_or(Value::Null);

    match method {
        "initialize" => Some(jsonrpc_result(
            req_id,
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "quant-agent-mcp",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        )),
        "ping" => Some(jsonrpc_result(req_id, json!({}))),
        "tools/list" => Some(jsonrpc_result(
            req_id,
            json!({
                "tools": tool_definitions().into_iter().filter(|tool| {
                    desk.is_none_or(|m| m.permits_tool(tool["name"].as_str().unwrap_or_default()))
                }).collect::<Vec<_>>()
            }),
        )),
        "tools/call" => {
            let params = req.get("params").cloned().unwrap_or_else(|| json!({}));
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(jsonrpc_error(req_id, -32602, "Missing tool name"));
            };
            if let Err(msg) = crate::cedar_guard::authorize_mcp_tool_call(
                "quantvibe-mcp",
                name,
                crate::cedar_guard::READONLY_MCP_TOOLS,
                false,
                false,
            ) {
                return Some(jsonrpc_error(req_id, -32601, msg));
            }
            if params
                .get("arguments")
                .is_some_and(|v| !v.is_object() && !v.is_null())
            {
                return Some(jsonrpc_error(req_id, -32602, "arguments must be an object"));
            }
            let args = params
                .get("arguments")
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            if let Some(m) = desk {
                if !m.permits_tool(name) || (name == "quantvibe_get_template"
                    && args.get("slug").and_then(Value::as_str).and_then(Mandate::from_slug) != Some(m)) {
                    return Some(jsonrpc_error(req_id, -32601, "Tool outside trader mandate"));
                }
            }
            let result = dispatch_readonly_tool(name, &args, client, desk).await;
            match result {
                Ok(val) => Some(jsonrpc_result(req_id, val)),
                Err((code, msg)) => Some(jsonrpc_error(req_id, code, msg)),
            }
        }
        other => Some(jsonrpc_error(
            req_id,
            -32601,
            format!("Method not found: {other}"),
        )),
    }
}

async fn dispatch_readonly_tool(
    name: &str,
    args: &Value,
    client: &QuantVibeClient,
    desk: Option<Mandate>,
) -> Result<Value, (i64, String)> {
    let scoped = |mut payload: Value| {
        if let Some(m) = desk { m.clean(&mut payload); }
        tool_ok(payload)
    };
    match name {
        "quantvibe_get_quotes" => {
            let Some(arr) = args.get("symbols").and_then(Value::as_array) else {
                return Err((-32602, "symbols array must be non-empty".to_string()));
            };
            if arr.len() > MAX_MCP_QUOTE_SYMBOLS {
                return Err((
                    -32602,
                    format!("symbols array exceeds limit of {MAX_MCP_QUOTE_SYMBOLS}"),
                ));
            }
            let mut symbols = Vec::with_capacity(arr.len());
            for item in arr {
                if let Some(raw) = item.as_str() {
                    if raw.chars().any(char::is_control) {
                        return Err((-32602, "symbol must not contain control chars".to_string()));
                    }
                    let canon = crate::symbols::canonicalize_symbol(raw);
                    if !canon.is_empty() {
                        symbols.push(canon);
                    }
                }
            }
            if symbols.is_empty() {
                return Err((-32602, "symbols array must be non-empty".to_string()));
            }
            match client.get_quotes(&symbols).await {
                Ok(v) => Ok(scoped(v)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_quotes error: {e}"))),
            }
        }
        "quantvibe_get_candlestick" => {
            let symbol = require_non_empty_arg(args, "symbol")?;
            let lookback_days = args
                .get("lookback_days")
                .and_then(Value::as_u64)
                .map(|v| u32::try_from(v).unwrap_or(u32::MAX))
                .or_else(|| {
                    args.get("period")
                        .and_then(Value::as_str)
                        .and_then(legacy_period_to_lookback_days)
                });
            let recent_bars = args
                .get("recent_bars")
                .and_then(Value::as_u64)
                .map(|v| u32::try_from(v).unwrap_or(u32::MAX));
            match client
                .get_candlestick(symbol, lookback_days, recent_bars)
                .await
            {
                Ok(v) => Ok(scoped(v)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_candlestick error: {e}"))),
            }
        }
        "quantvibe_discover_opportunities" => {
            let raw_strategy = args.get("strategy").and_then(Value::as_str);
            if raw_strategy.is_some_and(|s| s.chars().any(char::is_control)) {
                return Err((-32602, "strategy must not contain control chars".to_string()));
            }
            let strategy = desk.map(Mandate::discovery).or(raw_strategy);
            if args
                .get("categories")
                .is_some_and(|v| !v.is_array() && !v.is_null())
            {
                return Err((-32602, "categories must be an array".to_string()));
            }
            let categories: Vec<String> = if let Some(arr) =
                args.get("categories").and_then(Value::as_array)
            {
                if arr.len() > MAX_MCP_CATEGORIES {
                    return Err((
                        -32602,
                        format!("categories array exceeds limit of {MAX_MCP_CATEGORIES}"),
                    ));
                }
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    if let Some(raw) = item.as_str() {
                        if raw.chars().any(char::is_control) {
                            return Err((
                                -32602,
                                "category must not contain control chars".to_string(),
                            ));
                        }
                        let norm = raw.trim().to_ascii_lowercase();
                        if !norm.is_empty() {
                            out.push(norm);
                        }
                    }
                }
                out
            } else {
                Vec::new()
            };
            let requested_agent_id = args.get("agent_id").and_then(Value::as_str);
            let agent_id = resolve_scoped_agent_id(requested_agent_id, client, desk)?;
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .map(|v| usize::try_from(v).unwrap_or(usize::MAX))
                .or(Some(50));
            match client
                .discover_opportunities_for(strategy, &categories, agent_id, limit)
                .await
            {
                Ok(v) => Ok(scoped(v)),
                Err(e) => Ok(tool_err(format!(
                    "quantvibe_discover_opportunities error: {e}"
                ))),
            }
        }
        "quantvibe_get_options_chain" => {
            let symbol = require_non_empty_arg(args, "symbol")?;
            let expiration = args.get("expiration").and_then(Value::as_str);
            if expiration.is_some_and(|s| s.chars().any(char::is_control)) {
                return Err((-32602, "expiration must not contain control chars".to_string()));
            }
            match client.get_options_chain(symbol, expiration).await {
                Ok(v) => Ok(scoped(v)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_options_chain error: {e}"))),
            }
        }
        "quantvibe_get_ground_truth" => {
            let symbol = require_non_empty_arg(args, "symbol")?;
            match client.get_ground_truth(symbol).await {
                Ok(mut pack) => {
                    if let Some(m) = desk { m.scope_pack(symbol, &mut pack); }
                    Ok(tool_ok(serde_json::to_value(pack).unwrap_or_else(|_| json!({}))))
                }
                Err(e) => Ok(tool_err(format!("quantvibe_get_ground_truth error: {e}"))),
            }
        }
        "quantvibe_get_desk_card" => {
            let symbol = require_non_empty_arg(args, "symbol")?;
            match client.get_desk_card(symbol).await {
                Ok(v) => Ok(scoped_card_result(desk, &v, symbol)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_desk_card error: {e}"))),
            }
        }
        "quantvibe_get_tactical_card" => {
            let symbol = require_non_empty_arg(args, "symbol")?;
            match client.get_tactical_card(symbol).await {
                Ok(v) => Ok(scoped_card_result(desk, &v, symbol)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_tactical_card error: {e}"))),
            }
        }
        "quantvibe_get_agent_watchlist" => {
            let requested = require_non_empty_arg(args, "agent_id")?;
            let agent_id = resolve_scoped_agent_id(Some(requested), client, desk)?
                .ok_or_else(|| (-32602, "agent_id is required".to_string()))?;
            match client.get_agent_watchlist_and_focus(agent_id).await {
                Ok(wl) => Ok(scoped(json!({
                    "agent_id": agent_id,
                    "symbols": wl.symbols,
                    "watchlist": wl.symbols,
                    "manual_symbols": wl.manual_symbols,
                    "strategy_pool_items": wl.strategy_pool_items,
                    "bound_strategies": wl.bound_strategies,
                    "count": wl.symbols.len(),
                    "focus_categories": wl.focus_categories,
                    "focus_strategy": wl.focus_strategy,
                }))),
                Err(e) => Ok(tool_err(format!("quantvibe_get_agent_watchlist error: {e}"))),
            }
        }
        "quantvibe_get_agent_focus" => {
            let requested = require_non_empty_arg(args, "agent_id")?;
            let agent_id = resolve_scoped_agent_id(Some(requested), client, desk)?
                .ok_or_else(|| (-32602, "agent_id is required".to_string()))?;
            match client.get_agent_focus(agent_id).await {
                Ok(val) => Ok(scoped(val)),
                Err(e) => Ok(tool_err(format!("quantvibe_get_agent_focus error: {e}"))),
            }
        }
        "quantvibe_get_template" => {
            let slug = require_non_empty_arg(args, "slug")?;
            match client.get_template(slug).await {
                Ok(tpl) => Ok(scoped(serde_json::to_value(tpl).unwrap_or_else(|_| json!({})))),
                Err(crate::quantvibe_client::QuantVibeClientError::HttpStatus {
                    status: 404,
                    ..
                }) => {
                    if let Some(bundled) = get_bundled_template(slug) {
                        Ok(scoped(
                            serde_json::to_value(bundled).unwrap_or_else(|_| json!({})),
                        ))
                    } else {
                        Ok(tool_err(format!("template `{slug}` not found")))
                    }
                }
                Err(e) => Ok(tool_err(format!("quantvibe_get_template error: {e}"))),
            }
        }
        unknown => Err((
            -32601,
            format!(
                "Tool `{unknown}` is not available; quant-agent mcp-serve is strictly read-only and exposes zero execution tools."
            ),
        )),
    }
}

fn legacy_period_to_lookback_days(period: &str) -> Option<u32> {
    match period.trim().to_ascii_lowercase().as_str() {
        "5d" | "1w" => Some(7),
        "1mo" | "30d" => Some(30),
        "3mo" | "90d" => Some(90),
        "6mo" | "180d" => Some(180),
        "1y" | "12mo" | "365d" => Some(365),
        "2y" => Some(730),
        other => other
            .strip_suffix('d')
            .and_then(|n| n.parse::<u32>().ok()),
    }
}

/// Reads a single newline-delimited UTF-8 line capped at `max_bytes` without unbounded buffering.
/// Oversized lines are drained to the next newline (or EOF) and return `ErrorKind::InvalidData`.
pub async fn read_bounded_mcp_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<String>> {
    let mut out = Vec::new();
    let mut overflow = false;
    loop {
        let avail = reader.fill_buf().await?;
        if avail.is_empty() {
            if overflow {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "MCP JSON-RPC line exceeds maximum size",
                ));
            }
            if out.is_empty() {
                return Ok(None);
            }
            break;
        }
        let nl = avail.iter().position(|&b| b == b'\n');
        let slice = match nl {
            Some(pos) => &avail[..pos],
            None => avail,
        };
        if !overflow {
            if out.len().saturating_add(slice.len()) > max_bytes {
                overflow = true;
                out.clear();
            } else {
                out.extend_from_slice(slice);
            }
        }
        let consume_len = nl.map_or(avail.len(), |pos| pos + 1);
        reader.consume(consume_len);
        if nl.is_some() {
            if overflow {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "MCP JSON-RPC line exceeds maximum size",
                ));
            }
            break;
        }
    }
    if out.last() == Some(&b'\r') {
        out.pop();
    }
    String::from_utf8(out)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Runs the stdio JSON-RPC 2.0 MCP server loop (`quant-agent mcp-serve`).
pub async fn run_stdio_server(client: &QuantVibeClient) -> std::io::Result<()> {
    run_scoped_server(client, None).await
}

pub(crate) async fn run_scoped_server(client: &QuantVibeClient, desk: Option<Mandate>) -> std::io::Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);

    loop {
        let line = match read_bounded_mcp_line(&mut reader, MAX_MCP_LINE_BYTES).await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                let err_resp = jsonrpc_error(Value::Null, -32600, format!("Invalid Request: {e}"));
                let out = format!("{}\n", err_resp);
                stdout.write_all(out.as_bytes()).await?;
                stdout.flush().await?;
                continue;
            }
            Err(e) => return Err(e),
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err_resp = jsonrpc_error(Value::Null, -32700, format!("Parse error: {e}"));
                let out = format!("{}\n", err_resp);
                stdout.write_all(out.as_bytes()).await?;
                stdout.flush().await?;
                continue;
            }
        };

        if let Some(resp) = handle_scoped_request(parsed, client, desk).await {
            let out = format!("{}\n", resp);
            stdout.write_all(out.as_bytes()).await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mcp_lists_exactly_seven_readonly_tools_and_blocks_execution_tools() {
        let client = QuantVibeClient::new("http://127.0.0.1:1", None).unwrap();

        let init = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(init["result"]["serverInfo"]["name"], "quant-agent-mcp");

        // Notification returns None
        let notif = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            &client,
        )
        .await;
        assert!(notif.is_none());

        // Ping works
        let ping = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
            &client,
        )
        .await
        .unwrap();
        assert!(ping.get("result").is_some());

        // Tools list has EXACTLY 9 read-only tools and zero broker/order tools
        let list = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
            &client,
        )
        .await
        .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), READ_ONLY_MCP_TOOLS.len());
        let names: Vec<&str> = tools
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        for expected in READ_ONLY_MCP_TOOLS {
            assert!(names.contains(expected), "missing tool {expected}");
        }
        for name in &names {
            let lower = name.to_ascii_lowercase();
            assert!(!lower.contains("order"));
            assert!(!lower.contains("trade"));
            assert!(!lower.contains("broker"));
            assert!(!lower.contains("execute"));
            assert!(!lower.contains("alpaca"));
        }

        // Calling a hypothetical execution tool fails with -32601
        let bad = handle_jsonrpc_request(
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "place_order", "arguments": {"symbol": "NVDA"} }
            }),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(bad["error"]["code"], -32601);
    }

    #[tokio::test]
    async fn scoped_mcp_pins_agent_id_bounds_categories_and_only_falls_back_on_404() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tpl_hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tpl_hits_c = std::sync::Arc::clone(&tpl_hits);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let hits = std::sync::Arc::clone(&tpl_hits_c);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or("");
                    let (status, body) = if first.contains("/templates/system-value-core-quant") {
                        if hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                            ("500 Internal Server Error", r#"{"error":"boom"}"#.to_string())
                        } else {
                            ("404 Not Found", r#"{"error":"missing"}"#.to_string())
                        }
                    } else {
                        ("200 OK", format!(r#"{{"seen":{first:?},"items":[]}}"#))
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let client = QuantVibeClient::new_with_policy(
            format!("http://{addr}"),
            None,
            crate::config::UploadPolicy::LocalOnly,
            &[],
        )
        .unwrap()
        .with_retry_config(0, 0)
        .with_agent_id("ag_own");

        // Mismatched agent_id rejected when desk-scoped on watchlist, focus, and discover.
        for (tool, args) in [
            ("quantvibe_get_agent_watchlist", json!({"agent_id": "ag_other"})),
            ("quantvibe_get_agent_focus", json!({"agent_id": "ag_other"})),
            ("quantvibe_discover_opportunities", json!({"agent_id": "ag_other"})),
        ] {
            let resp = handle_scoped_request(
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}}),
                &client,
                Some(Mandate::LongTerm),
            )
            .await
            .unwrap();
            assert_eq!(resp["error"]["code"], -32601, "tool={tool} resp={resp}");
        }

        // Omitted agent_id on scoped discover pins to `ag_own`.
        let disc = handle_scoped_request(
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "quantvibe_discover_opportunities", "arguments": {}}}),
            &client,
            Some(Mandate::LongTerm),
        )
        .await
        .unwrap();
        assert_eq!(disc["result"]["isError"], false, "disc={disc}");
        assert!(disc["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("agent_id=ag_own"));

        // > MAX_MCP_CATEGORIES and control chars rejected with -32602.
        let too_many: Vec<Value> = (0..51).map(|i| json!(format!("cat_{i}"))).collect();
        for args in [
            json!({"categories": too_many}),
            json!({"categories": ["tech\n"]}),
            json!({"strategy": "value\r\n"}),
            json!({"agent_id": "ag_own\0"}),
        ] {
            let resp = handle_jsonrpc_request(
                json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "quantvibe_discover_opportunities", "arguments": args}}),
                &client,
            )
            .await
            .unwrap();
            assert_eq!(resp["error"]["code"], -32602, "resp={resp}");
        }

        // Template fallback happens on 404, NOT on 500 (even for a bundled slug).
        let err_500 = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "quantvibe_get_template", "arguments": {"slug": "system-value-core-quant"}}}),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(err_500["result"]["isError"], true);

        let ok_404 = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "quantvibe_get_template", "arguments": {"slug": "system-value-core-quant"}}}),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(ok_404["result"]["isError"], false);
    }
}
