//! Strictly causal, mandate-scoped Controlled Historical MCP Server.
//!
//! Enforces:
//! - Only `Mandate`-permitted read-only QuantVibe MCP tools (authorized via `omni-policy` Cedar).
//! - Hard point-in-time firewall (`date <= as_of_session`, `timestamp <= snapshot.as_of_utc`).
//! - Zero outbound network access, zero broker credentials, zero web search.
//! - Immutable ordered transcript of every tool call with canonical `response_sha256`.
//! - Dual transport: direct in-process OpenAI tool-calling dispatch AND loopback-only HTTP JSON-RPC 2.0.

use crate::dataset::{snapshot_is_at_or_after_close, DatasetPack, SessionSnapshot};
use crate::fs_safe::{canonical_json_bytes, sha256_hex};
use crate::mandate_scope::{
    authorize_mandate_mcp_tool, clean_value, discovery_lens, permits_tool, project_card,
    scope_ground_truth_pack,
};
use crate::portfolio::{average_true_range_14, simple_moving_average, wilder_rsi_14};
use anyhow::Result;
use chrono::NaiveDate;
use quant_agent::dlp::redact_secrets;
use quant_agent::mandate::Mandate;
use quant_agent::mcp_server::tool_definitions;
use quant_agent::risk::is_valid_symbol_charset;
use quant_agent::symbols::canonicalize_symbol;
use quant_agent::templates::ParsedTemplate;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

const MAX_QUOTE_SYMBOLS: usize = 100;
const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
pub const DEFAULT_HTTP_MAX_TRACE_ENTRIES: usize = 10_000;

#[derive(Debug, Default)]
struct TraceBuffer {
    entries: VecDeque<McpToolTraceEntry>,
    next_seq: usize,
    max_entries: Option<usize>,
}

impl TraceBuffer {
    fn set_max_entries(&mut self, cap: usize) {
        self.max_entries = Some(cap);
        while self.entries.len() > cap {
            self.entries.pop_front();
        }
    }

    fn push(&mut self, entry: McpToolTraceEntry) {
        if let Some(cap) = self.max_entries {
            if cap == 0 {
                return;
            }
            while self.entries.len() >= cap {
                self.entries.pop_front();
            }
        }
        self.entries.push_back(entry);
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpToolTraceEntry {
    pub seq: usize,
    pub as_of_session: String,
    pub tool_name: String,
    pub arguments: Value,
    pub is_error: bool,
    pub queried_symbols: Vec<String>,
    pub response_sha256: String,
    pub response_bytes_len: usize,
}

#[derive(Debug, Clone)]
pub struct McpDispatchResult {
    pub content_text: String,
    pub is_error: bool,
    pub trace: McpToolTraceEntry,
}

#[derive(Debug, Clone)]
pub struct ControlledMcpServer {
    dataset: Arc<DatasetPack>,
    mandate: Mandate,
    template: ParsedTemplate,
    agent_id: String,
    as_of_session: NaiveDate,
    snapshot_at_or_after_close: bool,
    trace: Arc<Mutex<TraceBuffer>>,
}

impl ControlledMcpServer {
    pub fn new(
        dataset: Arc<DatasetPack>,
        mandate: Mandate,
        template: ParsedTemplate,
        agent_id: impl Into<String>,
        as_of_session: NaiveDate,
    ) -> Result<Self> {
        // Verify the requested as_of_session has a validated frozen snapshot up front.
        let snap = dataset.snapshot_for(as_of_session)?;
        let snapshot_at_or_after_close = snapshot_is_at_or_after_close(snap, as_of_session)?;
        Ok(Self {
            dataset,
            mandate,
            template,
            agent_id: agent_id.into(),
            as_of_session,
            snapshot_at_or_after_close,
            trace: Arc::new(Mutex::new(TraceBuffer::default())),
        })
    }

    pub fn with_max_trace_entries(self, cap: usize) -> Self {
        self.trace
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_max_entries(cap);
        self
    }

    /// Sets a trace retention cap when none has been configured yet (used by HTTP server mode).
    pub fn ensure_max_trace_entries(&self, cap: usize) {
        let mut guard = self.trace.lock().unwrap_or_else(|e| e.into_inner());
        if guard.max_entries.is_none() {
            guard.set_max_entries(cap);
        }
    }

    pub fn mandate(&self) -> Mandate {
        self.mandate
    }

    pub fn as_of_session(&self) -> NaiveDate {
        self.as_of_session
    }

    pub fn dataset(&self) -> &DatasetPack {
        &self.dataset
    }

    pub fn snapshot_trace(&self) -> Vec<McpToolTraceEntry> {
        self.trace
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .iter()
            .cloned()
            .collect()
    }

    /// Returns mandate-filtered MCP tool definitions from `quant_agent::mcp_server::tool_definitions()`.
    pub fn tools_list(&self) -> Vec<Value> {
        tool_definitions()
            .into_iter()
            .filter(|t| {
                t.get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| permits_tool(self.mandate, name))
            })
            .collect()
    }

    /// Converts the mandate-filtered MCP tools directly into OpenAI `/chat/completions` `tools`
    /// function definitions (zero web search or non-MCP tools).
    pub fn openai_tools_schema(&self) -> Vec<Value> {
        self.tools_list()
            .into_iter()
            .map(|t| {
                let name = t.get("name").cloned().unwrap_or(Value::Null);
                let description = t.get("description").cloned().unwrap_or(Value::Null);
                let parameters = t
                    .get("inputSchema")
                    .cloned()
                    .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
                json!({
                    "type": "function",
                    "function": {
                        "name": name,
                        "description": description,
                        "parameters": parameters,
                    }
                })
            })
            .collect()
    }

    /// Dispatches a single MCP tool call strictly against the frozen `as_of_session` dataset,
    /// authorizing via `omni-policy` Cedar and recording an immutable transcript entry.
    pub fn dispatch_tool_call(&self, tool_name: &str, args: Value) -> McpDispatchResult {
        let norm_args = match args {
            Value::Null => json!({}),
            other => other,
        };
        let (payload_result, queried_symbols) = self.evaluate_tool(tool_name, &norm_args);
        let (content_text, is_error) = match payload_result {
            Ok(payload) => {
                let bytes = canonical_json_bytes(&payload);
                let text = String::from_utf8(bytes).unwrap_or_else(|_| payload.to_string());
                (text, false)
            }
            Err((_code, msg)) => {
                let safe = redact_secrets(&msg, &[]);
                let err_obj = json!({
                    "error": safe,
                    "tool": tool_name,
                    "as_of_session": self.as_of_session.to_string(),
                });
                let bytes = canonical_json_bytes(&err_obj);
                let text = String::from_utf8(bytes).unwrap_or_else(|_| err_obj.to_string());
                (text, true)
            }
        };

        let response_sha256 = sha256_hex(content_text.as_bytes());
        let response_bytes_len = content_text.len();

        let mut guard = self.trace.lock().unwrap_or_else(|e| e.into_inner());
        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.saturating_add(1);
        let trace = McpToolTraceEntry {
            seq,
            as_of_session: self.as_of_session.to_string(),
            tool_name: tool_name.to_owned(),
            arguments: norm_args,
            is_error,
            queried_symbols,
            response_sha256,
            response_bytes_len,
        };
        guard.push(trace.clone());

        McpDispatchResult {
            content_text,
            is_error,
            trace,
        }
    }

    /// Handles a JSON-RPC 2.0 MCP request strictly against frozen historical data.
    /// Returns `None` for notifications (`notifications/*` or absent `id`).
    pub fn handle_jsonrpc(&self, req: Value) -> Option<Value> {
        let id = req.get("id").cloned();
        let Some(method) = req.get("method").and_then(Value::as_str) else {
            return id
                .map(|req_id| jsonrpc_error(req_id, -32600, "Invalid Request: missing method"));
        };
        if method.starts_with("notifications/") || id.is_none() {
            return None;
        }
        let req_id = id.unwrap_or(Value::Null);

        match method {
            "initialize" => Some(jsonrpc_result(
                req_id,
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "quant-agent-controlled-historical-mcp",
                        "version": env!("CARGO_PKG_VERSION"),
                        "dataset_id": self.dataset.manifest.dataset_id,
                        "dataset_manifest_sha256": self.dataset.dataset_manifest_sha256,
                        "mandate": self.mandate.canonical_slug(),
                        "as_of_session": self.as_of_session.to_string(),
                    }
                }),
            )),
            "ping" => Some(jsonrpc_result(req_id, json!({}))),
            "tools/list" => Some(jsonrpc_result(
                req_id,
                json!({ "tools": self.tools_list() }),
            )),
            "tools/call" => {
                let params = req.get("params").cloned().unwrap_or(Value::Null);
                let Some(tool_name) = params.get("name").and_then(Value::as_str) else {
                    return Some(jsonrpc_error(
                        req_id,
                        -32602,
                        "tools/call requires params.name",
                    ));
                };
                if !permits_tool(self.mandate, tool_name)
                    || authorize_mandate_mcp_tool(&self.agent_id, self.mandate, tool_name).is_err()
                {
                    let args = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    // Record denied call in transcript for auditability while returning JSON-RPC -32601.
                    let _ = self.dispatch_tool_call(tool_name, args);
                    return Some(jsonrpc_error(
                        req_id,
                        -32601,
                        format!(
                            "Tool `{tool_name}` is not permitted by controlled MCP mandate `{}`",
                            self.mandate.canonical_slug()
                        ),
                    ));
                }
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let res = self.dispatch_tool_call(tool_name, args);
                Some(jsonrpc_result(
                    req_id,
                    json!({
                        "content": [{
                            "type": "text",
                            "text": res.content_text
                        }],
                        "isError": res.is_error
                    }),
                ))
            }
            other => Some(jsonrpc_error(
                req_id,
                -32601,
                format!("Unsupported MCP method `{other}`"),
            )),
        }
    }

    fn evaluate_tool(
        &self,
        tool_name: &str,
        args: &Value,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        if !permits_tool(self.mandate, tool_name) {
            return (
                Err((
                    -32601,
                    format!(
                        "Tool `{tool_name}` is blocked by mandate `{}` in controlled historical MCP",
                        self.mandate.canonical_slug()
                    ),
                )),
                Vec::new(),
            );
        }
        if let Err(reason) = authorize_mandate_mcp_tool(&self.agent_id, self.mandate, tool_name) {
            return (Err((-32601, reason)), Vec::new());
        }
        let snap = match self.dataset.snapshot_for(self.as_of_session) {
            Ok(s) => s,
            Err(e) => return (Err((-32603, e.to_string())), Vec::new()),
        };

        match tool_name {
            "quantvibe_get_quotes" => self.tool_get_quotes(args, snap),
            "quantvibe_get_candlestick" => self.tool_get_candlestick(args, snap),
            "quantvibe_discover_opportunities" => self.tool_discover_opportunities(args, snap),
            "quantvibe_get_options_chain" => self.tool_get_options_chain(args, snap),
            "quantvibe_get_ground_truth" => self.tool_get_ground_truth(args, snap),
            "quantvibe_get_desk_card" => self.tool_get_card(args, snap, &snap.desk_cards, "desk"),
            "quantvibe_get_tactical_card" => {
                self.tool_get_card(args, snap, &snap.tactical_cards, "tactical")
            }
            "quantvibe_get_agent_watchlist" => self.tool_get_watchlist(snap),
            "quantvibe_get_agent_focus" => self.tool_get_focus(snap),
            "quantvibe_get_template" => self.tool_get_template(args),
            _ => (
                Err((-32601, format!("Unknown controlled MCP tool `{tool_name}`"))),
                Vec::new(),
            ),
        }
    }

    fn tool_get_quotes(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let Some(arr) = args.get("symbols").and_then(Value::as_array) else {
            return (
                Err((-32602, "symbols array is required".to_owned())),
                Vec::new(),
            );
        };
        if arr.is_empty() || arr.len() > MAX_QUOTE_SYMBOLS {
            return (
                Err((
                    -32602,
                    format!("symbols must contain 1..={MAX_QUOTE_SYMBOLS} tickers"),
                )),
                Vec::new(),
            );
        }
        let mut requested = BTreeSet::new();
        for item in arr {
            let Some(raw) = item.as_str() else {
                return (
                    Err((-32602, "every symbol must be a string".to_owned())),
                    Vec::new(),
                );
            };
            let canon = canonicalize_symbol(raw);
            if !is_valid_symbol_charset(&canon) {
                return (Err((-32602, format!("invalid symbol `{raw}`"))), Vec::new());
            }
            requested.insert(canon);
        }

        let mut quotes = serde_json::Map::new();
        let mut found_syms = Vec::new();
        let half_spread_frac = self.dataset.manifest.cost_schedule.half_spread_bps / 10_000.0;
        for sym in &requested {
            if let Some(q) = snap.quotes.get(sym) {
                quotes.insert(
                    sym.clone(),
                    json!({
                        "symbol": sym,
                        "last_price": q.last_price,
                        "bid": q.bid,
                        "ask": q.ask,
                        "volume": q.volume,
                        "as_of_utc": q.as_of_utc,
                    }),
                );
                found_syms.push(sym.clone());
            } else if self.snapshot_at_or_after_close {
                if let Some(bar) = self.dataset.bar_on(sym, self.as_of_session) {
                    let bid = bar.bid.unwrap_or(bar.close * (1.0 - half_spread_frac));
                    let ask = bar.ask.unwrap_or(bar.close * (1.0 + half_spread_frac));
                    quotes.insert(
                        sym.clone(),
                        json!({
                            "symbol": sym,
                            "last_price": bar.close,
                            "bid": bid,
                            "ask": ask,
                            "volume": bar.volume,
                            "as_of_utc": snap.as_of_utc,
                        }),
                    );
                    found_syms.push(sym.clone());
                }
            }
        }
        (
            Ok(json!({
                "as_of_session": snap.as_of_session,
                "as_of_utc": snap.as_of_utc,
                "quotes": quotes,
            })),
            found_syms,
        )
    }

    fn tool_get_candlestick(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let sym = match parse_symbol_arg(args) {
            Ok(s) => s,
            Err(e) => return (Err(e), Vec::new()),
        };
        let lookback_days = args
            .get("lookback_days")
            .and_then(Value::as_u64)
            .unwrap_or(120)
            .clamp(5, 1000) as usize;
        let recent_bars = args
            .get("recent_bars")
            .and_then(Value::as_u64)
            .unwrap_or(20)
            .clamp(5, 40) as usize;

        // Strictly causal slice: NEVER reads any bar with date > self.as_of_session,
        // and withholds self.as_of_session's full-day high/low/close/volume until as_of_utc >= close.
        let bars = if self.snapshot_at_or_after_close {
            self.dataset.bars_up_to(&sym, self.as_of_session)
        } else if let Some(prev_day) = self.as_of_session.pred_opt() {
            self.dataset.bars_up_to(&sym, prev_day)
        } else {
            Vec::new()
        };
        if bars.is_empty() {
            return (
                Err((
                    -32602,
                    format!(
                        "no historical bars for `{sym}` as of {}",
                        self.as_of_session
                    ),
                )),
                Vec::new(),
            );
        }
        let start = bars.len().saturating_sub(lookback_days);
        let window = &bars[start..];
        let recent_start = window.len().saturating_sub(recent_bars);
        let recent: Vec<Value> = window[recent_start..]
            .iter()
            .map(|b| {
                json!({
                    "date": b.date,
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "volume": b.volume,
                })
            })
            .collect();

        let closes: Vec<f64> = window.iter().map(|b| b.close).collect();
        let sma_20 = simple_moving_average(&closes, 20);
        let sma_50 = simple_moving_average(&closes, 50);
        let rsi_14 = wilder_rsi_14(&closes);
        let atr_14 = average_true_range_14(window);
        let latest = window[window.len() - 1];

        (
            Ok(json!({
                "symbol": sym,
                "as_of_session": snap.as_of_session,
                "as_of_utc": snap.as_of_utc,
                "bars_count": window.len(),
                "latest_close": latest.close,
                "indicators": {
                    "sma_20": sma_20,
                    "sma_50": sma_50,
                    "rsi_14": rsi_14,
                    "atr_14": atr_14,
                },
                "recent_bars": recent,
            })),
            vec![sym],
        )
    }

    fn tool_discover_opportunities(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let limit = args
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(50)
            .clamp(1, 100) as usize;
        let categories: BTreeSet<String> = args
            .get("categories")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        let mut items = Vec::new();
        let mut queried = BTreeSet::new();
        for raw in &snap.opportunities {
            if items.len() >= limit {
                break;
            }
            if !categories.is_empty() {
                let matches_cat = raw
                    .get("category")
                    .and_then(Value::as_str)
                    .is_some_and(|c| categories.contains(&c.to_ascii_lowercase()))
                    || raw
                        .get("categories")
                        .and_then(Value::as_array)
                        .is_some_and(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .any(|c| categories.contains(&c.to_ascii_lowercase()))
                        });
                if !matches_cat {
                    continue;
                }
            }
            let mut cleaned = raw.clone();
            clean_value(self.mandate, &mut cleaned);
            if cleaned.is_null() {
                continue;
            }
            if let Some(sym) = cleaned.get("symbol").and_then(Value::as_str) {
                let canon = canonicalize_symbol(sym);
                if is_valid_symbol_charset(&canon) {
                    queried.insert(canon);
                }
            }
            items.push(cleaned);
        }

        (
            Ok(json!({
                "as_of_session": snap.as_of_session,
                "as_of_utc": snap.as_of_utc,
                "strategy": discovery_lens(self.mandate),
                "count": items.len(),
                "opportunities": items,
            })),
            queried.into_iter().collect(),
        )
    }

    fn tool_get_options_chain(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let sym = match parse_symbol_arg(args) {
            Ok(s) => s,
            Err(e) => return (Err(e), Vec::new()),
        };
        let Some(raw) = snap.options_chains.get(&sym) else {
            return (
                Err((
                    -32602,
                    format!("no options chain for `{sym}` as of {}", snap.as_of_session),
                )),
                Vec::new(),
            );
        };
        let mut chain = raw.clone();
        if let Some(exp_filter) = args.get("expiration").and_then(Value::as_str) {
            let trimmed = exp_filter.trim();
            for list_key in ["contracts", "calls", "puts"] {
                if let Some(contracts) = chain.get_mut(list_key).and_then(Value::as_array_mut) {
                    contracts.retain(|c| {
                        c.get("expiration")
                            .and_then(Value::as_str)
                            .is_some_and(|e| e == trimmed)
                    });
                }
            }
        }
        clean_value(self.mandate, &mut chain);
        (
            Ok(json!({
                "symbol": sym,
                "as_of_session": snap.as_of_session,
                "as_of_utc": snap.as_of_utc,
                "chain": chain,
            })),
            vec![sym],
        )
    }

    fn tool_get_ground_truth(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let sym = match parse_symbol_arg(args) {
            Ok(s) => s,
            Err(e) => return (Err(e), Vec::new()),
        };
        let Some(raw_pack) = snap.ground_truth.get(&sym) else {
            return (
                Err((
                    -32602,
                    format!(
                        "no frozen GroundTruthPack for `{sym}` as of {}",
                        snap.as_of_session
                    ),
                )),
                Vec::new(),
            );
        };
        let mut scoped = raw_pack.clone();
        scope_ground_truth_pack(self.mandate, &sym, &mut scoped);

        // Include strictly point-in-time frozen news items referencing this symbol.
        let sym_news: Vec<Value> = snap
            .news
            .iter()
            .filter(|n| n.symbols.iter().any(|s| canonicalize_symbol(s) == sym))
            .map(|n| {
                json!({
                    "source_ref": n.source_ref,
                    "headline": n.headline,
                    "available_at_utc": n.available_at_utc,
                    "summary": n.summary,
                })
            })
            .collect();

        (
            Ok(json!({
                "as_of_session": snap.as_of_session,
                "ground_truth": scoped,
                "point_in_time_news": sym_news,
            })),
            vec![sym],
        )
    }

    fn tool_get_card(
        &self,
        args: &Value,
        snap: &SessionSnapshot,
        cards: &std::collections::BTreeMap<String, Value>,
        kind: &str,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let sym = match parse_symbol_arg(args) {
            Ok(s) => s,
            Err(e) => return (Err(e), Vec::new()),
        };
        let Some(raw) = cards.get(&sym) else {
            return (
                Err((
                    -32602,
                    format!("no {kind} card for `{sym}` as of {}", snap.as_of_session),
                )),
                Vec::new(),
            );
        };
        let Some(card) = project_card(self.mandate, raw, &sym, true) else {
            return (
                Err((-32602, "Card outside trader mandate".to_owned())),
                Vec::new(),
            );
        };
        (
            Ok(json!({
                "symbol": sym,
                "as_of_session": snap.as_of_session,
                "as_of_utc": snap.as_of_utc,
                "card": card,
            })),
            vec![sym],
        )
    }

    fn tool_get_watchlist(
        &self,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let symbols = if snap.watchlist.is_empty() {
            self.dataset.manifest.universe.clone()
        } else {
            snap.watchlist.clone()
        };
        (
            Ok(json!({
                "as_of_session": snap.as_of_session,
                "watchlist": symbols,
            })),
            Vec::new(),
        )
    }

    fn tool_get_focus(
        &self,
        snap: &SessionSnapshot,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        (
            Ok(json!({
                "as_of_session": snap.as_of_session,
                "strategy_lens": discovery_lens(self.mandate),
                "focus_categories": snap.focus_categories,
            })),
            Vec::new(),
        )
    }

    fn tool_get_template(
        &self,
        args: &Value,
    ) -> (std::result::Result<Value, (i64, String)>, Vec<String>) {
        let Some(slug_raw) = args.get("slug").and_then(Value::as_str) else {
            return (Err((-32602, "slug is required".to_owned())), Vec::new());
        };
        let requested = quant_agent::config::AgentConfig::normalize_template_slug(slug_raw);
        let pinned = quant_agent::config::AgentConfig::normalize_template_slug(&self.template.slug);
        if requested != pinned {
            return (
                Err((
                    -32602,
                    format!(
                        "controlled benchmark pins template `{pinned}`; requested `{requested}` denied"
                    ),
                )),
                Vec::new(),
            );
        }
        (
            Ok(json!({
                "slug": self.template.slug,
                "name": self.template.name,
                "version": self.template.version,
                "content_sha256": self.template.content_sha256,
                "body_markdown": self.template.body_markdown,
            })),
            Vec::new(),
        )
    }
}

fn parse_symbol_arg(args: &Value) -> std::result::Result<String, (i64, String)> {
    let Some(raw) = args.get("symbol").and_then(Value::as_str) else {
        return Err((-32602, "symbol is required".to_owned()));
    };
    let canon = canonicalize_symbol(raw);
    if !is_valid_symbol_charset(&canon) {
        return Err((-32602, format!("invalid symbol `{raw}`")));
    }
    Ok(canon)
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

pub fn jsonrpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message.into() } })
}
