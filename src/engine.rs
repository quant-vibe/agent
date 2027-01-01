use crate::adapters::agent_swarm::{AgentSwarmAdapter, SwarmAdapterMode, SwarmIsolationPolicy};
use crate::adapters::codex::CodexCliAdapter;
use crate::adapters::deterministic::DeterministicAdapter;
use crate::adapters::mcp_external::McpExternalAdapter;
use crate::adapters::openai::OpenAiCompatibleAdapter;
use crate::adapters::{
    truncate_utf8_bytes, AdapterDecision, AdapterError, CycleContext, DecisionAdapter,
    MarketSessionContext, OrderAdjustment, TrajectoryEvent, MAX_TRAJECTORY_DETAIL_BYTES,
};
use crate::approvals::{
    is_definitive_broker_rejection, notify_pending_approval_webhook, today_et_session_start_utc,
    ApprovalError, ApprovalMetadata, ApprovalQueue, PendingApprovalRecord,
};
use crate::broker::alpaca::{parse_occ_option_symbol_full, AlpacaBroker};
use crate::broker::gateway::TradeGatewayBroker;
use crate::broker::{
    AssetSpec, Broker, BrokerError, BrokerFill, DailyOrderStats, LiveQuote, MarketClock,
    OpenOrder, OrderSubmission,
};
use crate::config::{AdapterKind, AgentConfig, BrokerKind, ConfigError, ExecutionEnv};
use crate::decimal::{DecimalError, DecimalValue, FixedDecimal};
use crate::dexter::{
    filter_cited_metrics, verify_execution_grounding, verify_grounding, DexterReport,
};
use crate::dlp::{
    redact_secrets, redact_telemetry_text, scan_json, scan_text, scan_text_with_runtime_secrets,
    DlpScanMode, DlpScanReport,
};
use crate::exit_manager::{
    build_exit_order_intent_for_side, deterministic_exit_client_order_id, ExitOrderManager,
    OrderFillCallbackEvent, UnprotectedHolding,
};
use crate::cycle_guards::{
    closed_session_stand_pat_decision, should_preserve_agent_open_order,
    should_skip_non_tradeable_session_llm, validate_order_adjustment_risk_bounds,
};
use crate::permission::{
    build_order_permission_input, build_permission_prompt_summary, build_sector_by_symbol,
    clamp_retry_conviction, compute_sliding_window_totals, evaluate_permission,
    extract_symbol_sector_industry,
    infer_us_market_session_with_mode, ledger_required_for_effect,
    resolve_effective_schedule_mode, velocity_ledger_enforced, MarketSession,
    PermissionFeedback, PermissionInputContext, PermissionOutcome, PermissionRiskEffect,
    PermissionSide, PermissionVerdict, ProFormaBook, TurboModeKind, VelocityEntry, VelocityLedger,
};
use crate::quantvibe_client::{
    compute_intent_commit_sha256, DecisionSnapshots, QuantVibeClient, QuantVibeClientError,
    MAX_FILLS_PER_BATCH,
};
use crate::risk::{
    compute_order_exposure_notional, evaluate_for_mandate, required_price_tick,
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, RejectedOrder,
    RiskEvalContext, RiskPolicy,
};
use crate::secrets::{SecretKeyName, SecretStore};
use crate::state::{
    candidate_sentinel_paths, classify_fill_outcome, AgentRuntimeState, PendingExitPlan,
    PendingExitPlanStatus, PendingOrderRecord, RuntimeStateStore,
};
use crate::symbols::{canonicalize_symbol, split_cited_metric_key, symbols_equal};
use crate::templates::{
    get_bundled_template, parse_template_markdown, ParsedTemplate, TemplateError,
    TemplateRiskProfile,
};
use crate::ui_config::{compose_effective_template, UiHistoryStore, UiReviewedSymbol};
use crate::wire::{
    format_occ_option_symbol, GroundTruthPackProto, HydratedOptionChain, HydratedOptionContract,
    StrategyTemplateVersionProto, SyncedAgentConfigSnapshot, SyncedNotificationsWire,
    SyncedRiskPolicyWire, TelemetryConfigSyncRequest, TelemetryFillProto,
    TelemetryFillsBatchRequest, TelemetryIntentCommitRequest, TelemetryLinkedOrder,
    TelemetryPositionProto, TelemetryRunRequest, TelemetrySnapshotRequest,
};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::America::New_York;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::time::Duration;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("configuration error: {0}")]
    Config(#[from] ConfigError),
    #[error("template error: {0}")]
    Template(#[from] TemplateError),
    #[error("decimal conversion error: {0}")]
    Decimal(#[from] DecimalError),
    #[error("broker error: {0}")]
    Broker(#[from] BrokerError),
    #[error("adapter error: {0}")]
    Adapter(#[from] AdapterError),
    #[error("QuantVibe client error: {0}")]
    Client(#[from] QuantVibeClientError),
    #[error("approval queue error: {0}")]
    Approval(#[from] ApprovalError),
    #[error("simulated broker telemetry blocked for non-loopback endpoint: {0}")]
    SimulatedTelemetryBlocked(String),
    #[error("pre-flight DLP check blocked telemetry push ({} violation(s))", .0.violations.len())]
    DlpBlocked(DlpScanReport),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CycleOptions {
    pub dry_run: bool,
    pub no_telemetry: bool,
    pub allow_live: bool,
    /// Optional deterministic clock override for offline tests only (never wired to CLI/HTTP/config).
    pub now_override: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PermissionAdaptationAttempt {
    pub initial_orders: Vec<OrderIntent>,
    pub feedback: Vec<PermissionFeedback>,
    pub adapted_orders: Vec<OrderIntent>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CycleSummary {
    #[serde(skip)]
    pub(crate) price_scope: Option<crate::price_review::Scope>,
    #[serde(skip)]
    pub(crate) news_scope: Option<crate::news_review::Scope>,
    pub run_id: String,
    pub agent_id: String,
    pub template_slug: String,
    pub template_version: String,
    pub template_sha256: String,
    pub adapter: String,
    pub broker: String,
    pub dry_run: bool,
    pub telemetry_pushed: bool,
    pub intent_commit_id: Option<String>,
    pub intent_commit_ids: Vec<String>,
    pub orders_proposed: usize,
    pub orders_approved: usize,
    pub orders_cancelled: usize,
    pub orders_skipped_duplicate: usize,
    #[serde(default)]
    pub orders_adjusted: usize,
    pub orders_pending: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unprotected_holdings: Vec<UnprotectedHolding>,
    pub orders_pending_approval: Vec<PendingApprovalRecord>,
    pub orders_rejected: Vec<RejectedOrder>,
    pub permission_feedback: Vec<PermissionFeedback>,
    pub permission_verdicts: Vec<PermissionVerdict>,
    pub permission_adaptation_attempts: Vec<PermissionAdaptationAttempt>,
    pub fills_executed: Vec<BrokerFill>,
    pub delayed_fills_synced: usize,
    /// Redacted, non-fatal post-execution telemetry failures (never abort the cycle).
    pub telemetry_errors: Vec<String>,
    /// Non-fatal HTTP 402 QuantVibe Intel subscription warnings (surfaced with pack_id and upgrade_url).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subscription_warnings: Vec<String>,
    pub dexter_report: DexterReport,
    pub post_trade_snapshot: AccountSnapshot,
    #[serde(default)]
    pub tool_calls_count: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_names: Vec<String>,
    #[serde(default)]
    pub web_searches_count: u32,
}

/// Deterministic agent-scoped `client_order_id` prefix (`qv-{sha256(agent_id)[..8]}-`, 12 chars).
pub fn agent_order_id_prefix(agent_id: &str) -> String {
    let mut h = Sha256::new();
    h.update(agent_id.trim().as_bytes());
    let digest = hex::encode(h.finalize());
    format!("qv-{}-", &digest[..8])
}

/// Computes a deterministic, agent-scoped, Alpaca-compliant (`<= 48` chars; exact 32 chars)
/// `client_order_id`: `qv-{sha256(agent_id)[..8]}-{det_hash20}`.
/// Deterministic per `(agent_id, cycle_id, order_index, symbol, side, order_type, qty, limit, stop)`
/// so HTTP retries / timeout recoveries via `by_client_order_id` remain strictly idempotent.
pub fn compute_agent_client_order_id(
    agent_id: &str,
    cycle_id: &str,
    order_index: usize,
    order: &OrderIntent,
) -> String {
    let prefix = agent_order_id_prefix(agent_id);
    let mut preimage = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}",
        agent_id.trim(),
        cycle_id.trim(),
        order_index,
        canonicalize_symbol(&order.symbol),
        order.side.as_wire_str(),
        order.order_type.as_wire_str(),
        order.quantity,
        order
            .limit_price
            .map(|p| p.to_string())
            .unwrap_or_default(),
        order.stop_price.map(|p| p.to_string()).unwrap_or_default(),
    );
    if order.order_class.is_some()
        || order.take_profit_price.is_some()
        || order.stop_loss_price.is_some()
        || order.stop_loss_limit_price.is_some()
    {
        preimage.push_str(&format!(
            "|{}|{}|{}|{}",
            order
                .order_class
                .map(crate::risk::OrderClass::as_wire_str)
                .unwrap_or(""),
            order
                .take_profit_price
                .map(|p| p.to_string())
                .unwrap_or_default(),
            order
                .stop_loss_price
                .map(|p| p.to_string())
                .unwrap_or_default(),
            order
                .stop_loss_limit_price
                .map(|p| p.to_string())
                .unwrap_or_default(),
        ));
    }
    let mut h = Sha256::new();
    h.update(preimage.as_bytes());
    let digest = hex::encode(h.finalize());
    format!("{prefix}{}", &digest[..20])
}

fn env_is_truthy(key: &str) -> bool {
    std::env::var(key).ok().is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "true" | "1" | "yes" | "on"
        )
    })
}

/// Public truthiness check for boolean environment flags (`true`/`1`/`yes`/`on`).
pub fn env_flag_is_truthy(key: &str) -> bool {
    env_is_truthy(key)
}

/// Builds a strictly non-secret, canonical configuration snapshot of the local AI trader for
/// one-way telemetry sync to QuantVibe Cloud UI.
///
/// Broker credentials, LLM API keys, gateway tokens, webhook URLs, and local filesystem paths
/// are structurally excluded from this payload.
pub fn build_synced_config_snapshot(
    config: &AgentConfig,
    paused: bool,
    kill_switch_active: bool,
    strict_swarm_only: bool,
    config_updated_at_utc: Option<&str>,
) -> SyncedAgentConfigSnapshot {
    let template_slug = config.normalized_template_slug();
    let tpl_profile = get_bundled_template(&template_slug)
        .map(|t| t.risk_profile)
        .unwrap_or_default();
    let policy = RiskPolicy::from_template_and_overrides_with_env(
        &tpl_profile,
        &config.risk_overrides,
        config.execution_env == ExecutionEnv::Live,
    )
    .unwrap_or_default();

    let adapter_str = match config.adapter {
        AdapterKind::Deterministic => "deterministic",
        AdapterKind::OpenAiCompatible => {
            if strict_swarm_only {
                "agent_acp"
            } else {
                "openai_compatible"
            }
        }
        AdapterKind::AgentCodex | AdapterKind::CodexCli => "agent_codex",
        AdapterKind::AgentAcp | AdapterKind::McpExternal => "agent_acp",
        AdapterKind::AgentSwarm => "agent_swarm",
    };

    let harness_str = match config.adapter {
        AdapterKind::Deterministic => "deterministic".to_string(),
        AdapterKind::OpenAiCompatible if !strict_swarm_only => "openai_compatible".to_string(),
        AdapterKind::CodexCli => "codex".to_string(),
        AdapterKind::McpExternal => "acp".to_string(),
        _ => config
            .effective_swarm_harness()
            .map(|h| h.as_str().to_string())
            .unwrap_or_else(|_| "auto".to_string()),
    };

    let model_str = match config.adapter {
        AdapterKind::Deterministic => String::new(),
        AdapterKind::OpenAiCompatible if !strict_swarm_only => config.openai_model.trim().to_string(),
        _ => config.effective_swarm_model().unwrap_or_default(),
    };

    let broker_str = match config.broker {
        Some(BrokerKind::TradeGateway) | None => "trade_gateway",
        Some(BrokerKind::Alpaca) => "alpaca",
    };

    let autonomy_mode = match (config.execution_env, config.permission_policy.as_ref()) {
        (ExecutionEnv::Paper, _) => "PAPER_AUTONOMOUS",
        (ExecutionEnv::Live, Some(pol))
            if pol.turbo_mode.mode == TurboModeKind::Full && pol.turbo_mode.confirm_full_turbo =>
        {
            "FULL_AGENT_CONTROL"
        }
        (ExecutionEnv::Live, Some(pol)) if pol.turbo_mode.mode == TurboModeKind::Limited => {
            "LIMITED_TURBO"
        }
        (ExecutionEnv::Live, _) => "HUMAN_REVIEW",
    };

    let mut symbols: Vec<String> = config
        .symbols
        .iter()
        .map(|s| canonicalize_symbol(s))
        .filter(|s| !s.is_empty())
        .collect();
    symbols.sort();
    symbols.dedup();

    let mut modules = config.enabled_prompt_modules.clone();
    modules.sort();
    modules.dedup();

    let custom_prompt = config
        .custom_system_prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(16_000).collect::<String>());

    let risk_policy = SyncedRiskPolicyWire {
        max_single_position_pct: policy.max_single_position_pct.to_f64(),
        max_options_allocation_pct: policy.max_options_allocation_pct.to_f64(),
        max_single_option_position_pct: policy.max_single_option_position_pct.map(|d| d.to_f64()),
        max_order_notional_usd: policy.max_order_notional_usd.map(|d| d.to_f64()),
        target_invested_cap_usd: policy.target_invested_cap_usd.map(|d| d.to_f64()),
        force_exit_to_target: policy
            .target_invested_cap_usd
            .map(|_| policy.force_exit_to_target),
        max_daily_drawdown_pct: policy.max_daily_drawdown_pct.to_f64(),
        max_daily_loss_usd: policy.max_daily_loss_usd.map(|d| d.to_f64()),
        max_daily_gross_notional_usd: policy.max_daily_gross_notional_usd.map(|d| d.to_f64()),
        max_option_spread_pct: Some(policy.max_option_spread_pct.to_f64()),
        same_session_reentry_cooldown_mins: policy.same_session_reentry_cooldown_mins,
        max_single_underlying_delta_pct: policy.max_single_underlying_delta_pct.map(|d| d.to_f64()),
        max_option_iv: policy.max_option_iv.map(|d| d.to_f64()),
        block_entries_on_ground_truth_unavailable: policy.block_entries_on_ground_truth_unavailable,
        regime_policy: Some(policy.regime_policy.clone()),
        max_orders_per_cycle: policy.max_orders_per_cycle,
        max_orders_per_day: policy.max_orders_per_day,
        max_limit_collar_pct: policy.max_limit_collar_pct.to_f64(),
        max_gross_leverage: policy.max_gross_leverage.to_f64(),
        allow_options: policy.allow_options,
        allow_short: policy.allow_short,
        allow_short_options: policy.allow_short_options,
        allow_margin: policy.allow_margin,
        allow_market_orders: policy.allow_market_orders,
        allow_stop_market_orders: policy.allow_stop_market_orders,
        allow_extended_hours: policy.allow_extended_hours,
        enforce_pdt_guard: policy.enforce_pdt_guard,
        require_bracket_on_entry: policy.require_bracket_on_entry,
        auto_place_exit_orders: policy.auto_place_exit_orders,
        wash_sale_policy: policy.wash_sale_policy.as_str().to_string(),
    };

    let notifications = SyncedNotificationsWire {
        notify_hub_configured: crate::notify::NotifyHubConfig::from_env().is_some(),
        bark_configured: crate::notify::BarkConfig::from_env().is_some(),
    };

    let mut snap = SyncedAgentConfigSnapshot {
        schema_version: 1,
        agent_id: config.agent_id.clone(),
        execution_env: config.execution_env.as_str().to_ascii_lowercase(),
        autonomy_mode: autonomy_mode.to_string(),
        adapter: adapter_str.to_string(),
        harness: harness_str,
        model: model_str,
        broker: broker_str.to_string(),
        template_slug,
        prompt_mode: config.prompt_mode.as_str().to_string(),
        enabled_prompt_modules: modules,
        custom_system_prompt: custom_prompt,
        interval_seconds: config.interval_seconds,
        exit_monitor_interval_secs: config.exit_monitor_interval_secs,
        schedule_mode: config.effective_schedule_mode().as_str().to_string(),
        symbols,
        benchmark_symbol: canonicalize_symbol(&config.benchmark_symbol),
        manage_only_configured_symbols: config.manage_only_configured_symbols,
        sync_all_account_fills: config.sync_all_account_fills,
        push_telemetry: config.push_telemetry,
        commit_intents: config.commit_intents,
        upload_policy: config.upload_policy.as_str().to_string(),
        paused,
        kill_switch_active,
        strict_swarm_only,
        notifications,
        risk_policy,
        config_updated_at_utc: String::new(),
        config_sha256: String::new(),
    };

    // Deterministic SHA-256 over canonical fields (excluding timestamps/sha itself).
    if let Ok(canonical) = serde_json::to_vec(&snap) {
        let mut hasher = Sha256::new();
        hasher.update(&canonical);
        snap.config_sha256 = hex::encode(hasher.finalize());
    }
    snap.config_updated_at_utc = config_updated_at_utc
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| Utc::now().to_rfc3339());
    snap
}

const MAX_TELEMETRY_TOOL_NAMES: usize = 64;
const MAX_TELEMETRY_TOOL_NAME_BYTES: usize = 128;
const MAX_TELEMETRY_TRAJECTORY_JSON_BYTES: usize = 65_536;

fn resolve_cycle_now_override(opts: CycleOptions) -> Option<DateTime<Utc>> {
    if opts.allow_live {
        None
    } else {
        opts.now_override
    }
}

fn collect_telemetry_extra_secrets() -> Vec<String> {
    let mut secrets = Vec::new();
    let mut seen = HashSet::new();
    for val in SecretStore::default_store().stored_values_for_redaction() {
        let trimmed = val.trim();
        if trimmed.len() >= 4 && seen.insert(trimmed.to_string()) {
            secrets.push(trimmed.to_string());
        }
    }
    for env_key in [
        "ALPACA_API_KEY",
        "ALPACA_SECRET_KEY",
        "APCA_API_KEY_ID",
        "APCA_API_SECRET_KEY",
        "OPENAI_API_KEY",
        "AGENT_AI_API_KEY",
        "AGENT_SWARM_TOKEN",
        "QUANTVIBE_API_KEY",
        "TRADE_GATEWAY_TOKEN",
        "QUANTVIBE_TRADE_GATEWAY_TOKEN",
        "TRADE_GATEWAY_AUTH_TOKEN",
        "QUANT_GATEWAY_AUTH_TOKEN",
        "AGENT_ROOM_API_KEY",
    ] {
        if let Ok(val) = std::env::var(env_key) {
            let trimmed = val.trim();
            if trimmed.len() >= 4 && seen.insert(trimmed.to_string()) {
                secrets.push(trimmed.to_string());
            }
        }
    }
    secrets
}

fn build_telemetry_tool_names(raw: &[String], extra_secrets: &[&str]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for entry in raw {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let redacted = redact_telemetry_text(trimmed, extra_secrets);
        let mut bounded = truncate_utf8_bytes(redacted.trim(), MAX_TELEMETRY_TOOL_NAME_BYTES);
        if !scan_text_with_runtime_secrets(&bounded, DlpScanMode::TelemetryPayload, extra_secrets)
            .passed
        {
            bounded = "[REDACTED]".to_string();
        }
        if bounded.is_empty() || !seen.insert(bounded.clone()) {
            continue;
        }
        out.push(bounded);
        if out.len() >= MAX_TELEMETRY_TOOL_NAMES {
            break;
        }
    }
    out
}

fn sanitize_trajectory_field(raw: &str, extra_secrets: &[&str], max_bytes: usize) -> String {
    let redacted = redact_telemetry_text(raw.trim(), extra_secrets);
    let bounded = truncate_utf8_bytes(redacted.trim(), max_bytes);
    if scan_text_with_runtime_secrets(&bounded, DlpScanMode::TelemetryPayload, extra_secrets).passed {
        bounded
    } else {
        "[REDACTED]".to_string()
    }
}

fn build_telemetry_trajectory_json(
    raw: &[TrajectoryEvent],
    extra_secrets: &[&str],
) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    let mut events: Vec<TrajectoryEvent> = raw
        .iter()
        .map(|ev| TrajectoryEvent {
            seq: ev.seq,
            kind: sanitize_trajectory_field(&ev.kind, extra_secrets, 64),
            name: sanitize_trajectory_field(&ev.name, extra_secrets, MAX_TELEMETRY_TOOL_NAME_BYTES),
            status: sanitize_trajectory_field(&ev.status, extra_secrets, 64),
            detail: ev.detail.as_deref().and_then(|d| {
                let s = sanitize_trajectory_field(d, extra_secrets, MAX_TRAJECTORY_DETAIL_BYTES);
                (!s.is_empty()).then_some(s)
            }),
        })
        .collect();

    let finalize = |cand: String| -> Option<String> {
        if scan_text(&cand, DlpScanMode::TelemetryPayload).passed
            && scan_text_with_runtime_secrets(&cand, DlpScanMode::TelemetryPayload, extra_secrets)
                .passed
        {
            Some(cand)
        } else {
            None
        }
    };

    let encoded = serde_json::to_string(&events).ok()?;
    if encoded.len() <= MAX_TELEMETRY_TRAJECTORY_JSON_BYTES {
        return finalize(encoded);
    }

    let finished_pos = events.iter().rposition(|ev| ev.kind == "finished");
    for idx in 0..events.len() {
        if Some(idx) == finished_pos || events[idx].detail.take().is_none() {
            continue;
        }
        if let Ok(candidate) = serde_json::to_string(&events) {
            if candidate.len() <= MAX_TELEMETRY_TRAJECTORY_JSON_BYTES {
                return finalize(candidate);
            }
        }
    }

    let preserved_finished = finished_pos.map(|idx| events[idx].clone());
    let mut non_finished: std::collections::VecDeque<TrajectoryEvent> = events
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| Some(*idx) != finished_pos)
        .map(|(_, ev)| ev)
        .collect();

    while !non_finished.is_empty() {
        non_finished.pop_front();
        let mut combined: Vec<TrajectoryEvent> = non_finished.iter().cloned().collect();
        if let Some(ref fin) = preserved_finished {
            combined.push(fin.clone());
        }
        if let Ok(candidate) = serde_json::to_string(&combined) {
            if candidate.len() <= MAX_TELEMETRY_TRAJECTORY_JSON_BYTES {
                return finalize(candidate);
            }
        }
    }

    if let Some(mut fin) = preserved_finished {
        fin.detail = None;
        if let Ok(candidate) = serde_json::to_string(&vec![fin]) {
            if candidate.len() <= MAX_TELEMETRY_TRAJECTORY_JSON_BYTES {
                return finalize(candidate);
            }
        }
    }
    Some("[]".to_string())
}

pub fn build_config_sync_request(
    config: &AgentConfig,
    paused: bool,
    kill_switch_active: bool,
    strict_swarm_only: bool,
    config_updated_at_utc: Option<&str>,
    source: &str,
) -> TelemetryConfigSyncRequest {
    let now = Utc::now();
    let synced_at_utc = now.to_rfc3339();
    let snap = build_synced_config_snapshot(
        config,
        paused,
        kill_switch_active,
        strict_swarm_only,
        config_updated_at_utc,
    );
    let sha_short: String = snap.config_sha256.chars().take(16).collect();
    let idempotency_key = format!(
        "cfg-{}-{}-{}",
        sha_short,
        now.timestamp_millis(),
        &Uuid::new_v4().simple().to_string()[..8]
    );
    TelemetryConfigSyncRequest {
        agent_id: config.agent_id.clone(),
        idempotency_key,
        source: source.trim().to_string(),
        synced_at_utc,
        config: snap,
    }
}

/// Checks dynamic local kill-switch state (P0-11): `QUANTVIBE_KILL_SWITCH=true` OR
/// presence of configured `kill_switch_file` / `QUANTVIBE_KILL_SWITCH_FILE` / scoped default.
pub fn is_kill_switch_active(config: &AgentConfig) -> bool {
    if env_is_truthy("QUANTVIBE_KILL_SWITCH") {
        return true;
    }
    candidate_sentinel_paths(
        config,
        config.kill_switch_file.as_deref(),
        "QUANTVIBE_KILL_SWITCH_FILE",
        "kill_switch",
    )
    .into_iter()
    .any(|p| p.exists())
}

/// Checks 0ms local Turbo revocation state: `QUANTVIBE_TURBO_REVOKED=true` OR presence of
/// `config.turbo_revoke_file` / `QUANTVIBE_TURBO_REVOKE_FILE` / scoped default.
pub fn is_turbo_revoked(config: &AgentConfig) -> bool {
    if env_is_truthy("QUANTVIBE_TURBO_REVOKED") {
        return true;
    }
    candidate_sentinel_paths(
        config,
        config.turbo_revoke_file.as_deref(),
        "QUANTVIBE_TURBO_REVOKE_FILE",
        "turbo_revoked",
    )
    .into_iter()
    .any(|p| p.exists())
}

/// Single shared velocity-ledger path resolver (engine + approvals + CLI).
pub use crate::state::resolve_velocity_ledger_path;

/// Clamps a remote template's `TemplateRiskProfile` against a local/bundled baseline so remote
/// template fetches can NEVER silently loosen risk bounds (P1-5).
pub fn clamp_remote_risk_profile(
    remote: &TemplateRiskProfile,
    baseline: &TemplateRiskProfile,
) -> TemplateRiskProfile {
    clamp_remote_risk_profile_with_env(remote, baseline, false)
}

pub fn clamp_remote_risk_profile_with_env(
    remote: &TemplateRiskProfile,
    baseline: &TemplateRiskProfile,
    is_live: bool,
) -> TemplateRiskProfile {
    TemplateRiskProfile {
        allow_options: remote.allow_options && baseline.allow_options,
        allow_short: remote.allow_short && baseline.allow_short,
        max_single_position_pct: if remote.max_single_position_pct.is_finite()
            && (0.0..=1.0).contains(&remote.max_single_position_pct)
        {
            remote
                .max_single_position_pct
                .min(baseline.max_single_position_pct)
        } else {
            baseline.max_single_position_pct
        },
        max_options_allocation_pct: if remote.max_options_allocation_pct.is_finite()
            && (0.0..=1.0).contains(&remote.max_options_allocation_pct)
        {
            remote
                .max_options_allocation_pct
                .min(baseline.max_options_allocation_pct)
        } else {
            baseline.max_options_allocation_pct
        },
        max_single_option_position_pct: {
            let valid_r = remote
                .max_single_option_position_pct
                .filter(|v| v.is_finite() && (0.0..=1.0).contains(v));
            match (valid_r, baseline.max_single_option_position_pct) {
                (Some(r), Some(b)) => Some(r.min(b)),
                (Some(r), None) => Some(r),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        },
        max_daily_drawdown_pct: {
            let valid_r = remote
                .max_daily_drawdown_pct
                .filter(|v| v.is_finite() && (0.001..=1.0).contains(v));
            match (valid_r, baseline.max_daily_drawdown_pct) {
                (Some(r), Some(b)) => Some(r.min(b)),
                (Some(r), None) => Some(r),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        },
        same_session_reentry_cooldown_mins: match (
            remote.same_session_reentry_cooldown_mins,
            baseline.same_session_reentry_cooldown_mins,
        ) {
            (Some(r), Some(b)) => Some(r.max(b)),
            (Some(r), None) => Some(r),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        },
        max_single_underlying_delta_pct: match (
            remote.max_single_underlying_delta_pct,
            baseline.max_single_underlying_delta_pct,
        ) {
            (Some(r), Some(b)) => Some(r.min(b)),
            (Some(r), None) => Some(r),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        },
        max_option_iv: match (remote.max_option_iv, baseline.max_option_iv) {
            (Some(r), Some(b)) => Some(r.min(b)),
            (Some(r), None) => Some(r),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        },
        block_entries_on_ground_truth_unavailable: match (
            remote.block_entries_on_ground_truth_unavailable,
            baseline.block_entries_on_ground_truth_unavailable,
        ) {
            (Some(r), Some(b)) => Some(r || b),
            (Some(r), None) => Some(r),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        },
        regime_policy: crate::regime_policy::RegimePolicyOverrides::clamp_against_with_env(
            remote.regime_policy.as_ref(),
            baseline.regime_policy.as_ref(),
            is_live,
        ),
        max_orders_per_cycle: remote
            .max_orders_per_cycle
            .min(baseline.max_orders_per_cycle),
        allow_market_orders: remote.allow_market_orders && baseline.allow_market_orders,
        allow_stop_market_orders: remote.allow_stop_market_orders
            && baseline.allow_stop_market_orders,
        max_limit_collar_pct: remote
            .max_limit_collar_pct
            .min(baseline.max_limit_collar_pct),
        allow_extended_hours: remote.allow_extended_hours && baseline.allow_extended_hours,
        require_bracket_on_entry: remote.require_bracket_on_entry
            || baseline.require_bracket_on_entry,
        auto_place_exit_orders: remote.auto_place_exit_orders
            || baseline.auto_place_exit_orders,
        wash_sale_policy: remote.wash_sale_policy.stricter(baseline.wash_sale_policy),
        min_reward_risk_ratio: {
            let valid_rr = remote
                .min_reward_risk_ratio
                .filter(|v| v.is_finite() && *v > 0.0 && *v <= 20.0);
            match (valid_rr, baseline.min_reward_risk_ratio) {
                (Some(r), Some(b)) => Some(r.max(b)),
                (Some(r), None) => Some(r.max(0.50)),
                (None, Some(b)) => Some(b),
                (None, None) => remote.min_reward_risk_ratio.map(|_| 0.50),
            }
        },
        min_discretionary_close_rr: {
            let valid_d = remote
                .min_discretionary_close_rr
                .filter(|v| v.is_finite() && *v >= 0.0 && *v <= 20.0);
            match (valid_d, baseline.min_discretionary_close_rr) {
                (Some(r), Some(b)) => Some(r.max(b)),
                (Some(r), None) => Some(r),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        },
        max_trade_risk_pct_nav: {
            let valid_risk = remote
                .max_trade_risk_pct_nav
                .filter(|v| v.is_finite() && *v > 0.0 && *v <= 1.0);
            match (valid_risk, baseline.max_trade_risk_pct_nav) {
                (Some(r), Some(b)) => Some(r.min(b)),
                (Some(r), None) => Some(r),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        },
    }
}

pub fn build_broker_from_config(
    config: &AgentConfig,
    opts: CycleOptions,
) -> Result<Box<dyn Broker>, BrokerError> {
    build_broker_from_config_with_secrets(config, opts, &SecretStore::default_store())
}

pub fn build_broker_from_config_with_secrets(
    config: &AgentConfig,
    opts: CycleOptions,
    secret_store: &SecretStore,
) -> Result<Box<dyn Broker>, BrokerError> {
    // Broker API keys (`ALPACA_*`) are NEVER stored in quant-agent's local vault;
    // env fallback exists strictly for legacy CLI/unit tests when not in strict gateway mode.
    let strict_gateway_only = env_is_truthy("QUANTVIBE_STRICT_GATEWAY_ONLY");
    let alpaca_key = std::env::var("ALPACA_API_KEY").unwrap_or_default();
    let alpaca_secret = std::env::var("ALPACA_SECRET_KEY").unwrap_or_default();
    let has_alpaca_key = !alpaca_key.trim().is_empty();
    let has_alpaca_secret = !alpaca_secret.trim().is_empty();
    let has_alpaca_creds = has_alpaca_key && has_alpaca_secret;
    let base_override = std::env::var("ALPACA_BASE_URL").ok();
    let confirm_live =
        config.confirm_live_trading || env_is_truthy("QUANTVIBE_CONFIRM_LIVE_TRADING");

    let gateway_url = config
        .trade_gateway_url
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("TRADE_GATEWAY_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            std::env::var("QUANTVIBE_TRADE_GATEWAY_URL")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    let gateway_token = secret_store.resolve_runtime_secret(SecretKeyName::TradeGatewayToken);

    let wants_gateway = config.broker == Some(BrokerKind::TradeGateway)
        || (config.broker.is_none() && gateway_url.is_some())
        || strict_gateway_only;

    if wants_gateway {
        let Some(url) = gateway_url else {
            return Err(BrokerError::MissingCredentials(
                "TRADE_GATEWAY_URL (and TRADE_GATEWAY_TOKEN) are required: all trades must route through quantvibe-trade-gateway so broker keys and guardrails stay isolated in the gateway".into(),
            ));
        };
        let broker = TradeGatewayBroker::new(
            url,
            gateway_token,
            config.execution_env,
            config.alpaca_paper,
            opts.allow_live,
            confirm_live,
        )?
        .with_schedule_mode(config.effective_schedule_mode());
        return Ok(Box::new(broker));
    }

    if !has_alpaca_creds {
        if has_alpaca_key != has_alpaca_secret {
            return Err(BrokerError::MissingCredentials(
                "partial Alpaca credentials detected (set both ALPACA_API_KEY and ALPACA_SECRET_KEY)".into(),
            ));
        }
        return Err(BrokerError::MissingCredentials(
            "ALPACA_API_KEY and ALPACA_SECRET_KEY are required (or configure `broker: \"trade_gateway\"` with TRADE_GATEWAY_URL)".into(),
        ));
    }

    let broker = AlpacaBroker::new_with_base_override(
        alpaca_key,
        alpaca_secret,
        config.execution_env,
        config.alpaca_paper,
        opts.allow_live,
        confirm_live,
        base_override.as_deref(),
    )?
    .with_schedule_mode(config.effective_schedule_mode());
    Ok(Box::new(broker))
}

pub fn build_adapter_from_config(
    config: &AgentConfig,
) -> Result<Box<dyn DecisionAdapter>, AdapterError> {
    build_adapter_from_config_with_secrets(config, &SecretStore::default_store())
}

pub fn build_adapter_from_config_with_secrets(
    config: &AgentConfig,
    secret_store: &SecretStore,
) -> Result<Box<dyn DecisionAdapter>, AdapterError> {
    let strict_swarm_only = env_is_truthy("QUANTVIBE_STRICT_SWARM_ONLY");
    let swarm_auth_token = || {
        secret_store
            .resolve_runtime_secret(SecretKeyName::QuantvibeSwarmToken)
            .or_else(|| {
                std::env::var("AGENT_SWARM_TOKEN")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
    };
    let agent_ai_key = || secret_store.resolve_runtime_secret(SecretKeyName::AgentAiApiKey);
    let isolation_policy = config
        .swarm_isolation_policy
        .as_deref()
        .map(SwarmIsolationPolicy::parse)
        .transpose()?
        .unwrap_or_default();

    match config.adapter {
        AdapterKind::Deterministic => Ok(Box::new(DeterministicAdapter::new())),
        AdapterKind::OpenAiCompatible => {
            if strict_swarm_only {
                return Err(AdapterError::Configuration(
                    "direct openai_compatible / LLM API calls are disabled when QUANTVIBE_STRICT_SWARM_ONLY=1; use isolated `agent_acp`, `agent_codex`, `agent_swarm`, or `$0` `deterministic` mode".into(),
                ));
            }
            let api_key = agent_ai_key()
                .or_else(|| {
                    std::env::var("OPENAI_API_KEY")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                })
                .unwrap_or_default();
            let adapter = OpenAiCompatibleAdapter::new(
                config.openai_base_url.clone(),
                config.openai_model.clone(),
                api_key,
            )?;
            Ok(Box::new(adapter))
        }
        AdapterKind::CodexCli => {
            // Route through the isolated `agent-swarm` / `agent-codex` Protobuf orchestrator
            // whenever a swarm endpoint is configured or strict swarm-only isolation is enabled.
            if strict_swarm_only || config.swarm_endpoint.is_some() {
                let endpoint = config
                    .swarm_endpoint
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        crate::adapters::agent_swarm::DEFAULT_CODEX_SWARM_ENDPOINT.to_string()
                    });
                let model = config.effective_swarm_model();
                return Ok(Box::new(
                    AgentSwarmAdapter::new(
                        SwarmAdapterMode::Codex,
                        endpoint,
                        crate::adapters::agent_swarm::SwarmHarness::Codex,
                        model,
                        swarm_auth_token(),
                    )?
                    .with_agent_ai_api_key(agent_ai_key())
                    .with_isolation_policy(isolation_policy)
                    .with_quantvibe_endpoints(&config.api_base_url, &config.mcp_base_url)
                    .with_swarm_mcp_url(config.swarm_mcp_url.clone()),
                ));
            }
            let model = if config.openai_model.trim().is_empty() {
                None
            } else {
                Some(config.openai_model.clone())
            };
            Ok(Box::new(
                CodexCliAdapter::new(None, model)
                    .with_quantvibe_endpoints(&config.api_base_url, &config.mcp_base_url),
            ))
        }
        AdapterKind::McpExternal => {
            // Route through the isolated `agent-swarm` / `agent-acp` Protobuf orchestrator
            // whenever a swarm endpoint is configured or strict swarm-only isolation is enabled.
            if strict_swarm_only || config.swarm_endpoint.is_some() {
                let endpoint = config
                    .swarm_endpoint
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        crate::adapters::agent_swarm::DEFAULT_ACP_SWARM_ENDPOINT.to_string()
                    });
                let harness = config
                    .effective_swarm_harness()
                    .unwrap_or(crate::adapters::agent_swarm::SwarmHarness::Acp);
                let model = config.effective_swarm_model();
                return Ok(Box::new(
                    AgentSwarmAdapter::new(
                        SwarmAdapterMode::Acp,
                        endpoint,
                        harness,
                        model,
                        swarm_auth_token(),
                    )?
                    .with_agent_ai_api_key(agent_ai_key())
                    .with_isolation_policy(isolation_policy)
                    .with_quantvibe_endpoints(&config.api_base_url, &config.mcp_base_url)
                    .with_swarm_mcp_url(config.swarm_mcp_url.clone()),
                ));
            }
            Ok(Box::new(McpExternalAdapter::new(
                config.mcp_external_bind.clone(),
                None,
            )))
        }
        AdapterKind::AgentSwarm | AdapterKind::AgentCodex | AdapterKind::AgentAcp => {
            let mode = match config.adapter {
                AdapterKind::AgentCodex => SwarmAdapterMode::Codex,
                AdapterKind::AgentAcp => SwarmAdapterMode::Acp,
                _ => SwarmAdapterMode::Swarm,
            };
            let endpoint = config.effective_swarm_endpoint().ok_or_else(|| {
                AdapterError::Configuration(
                    "swarm_endpoint (or QUANTVIBE_SWARM_ENDPOINT) is required for agent_swarm adapter"
                        .into(),
                )
            })?;
            let harness = config
                .effective_swarm_harness()
                .map_err(|e| AdapterError::Configuration(e.to_string()))?;
            let model = config.effective_swarm_model();
            Ok(Box::new(
                AgentSwarmAdapter::new(mode, endpoint, harness, model, swarm_auth_token())?
                    .with_agent_ai_api_key(agent_ai_key())
                    .with_isolation_policy(isolation_policy)
                    .with_quantvibe_endpoints(&config.api_base_url, &config.mcp_base_url)
                    .with_swarm_mcp_url(config.swarm_mcp_url.clone()),
            ))
        }
    }
}

/// Parse a strict `major.minor.patch` numeric version triple (optional leading `v`).
fn parse_semver_triple(raw: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw.trim().strip_prefix('v').unwrap_or(raw.trim());
    let mut parts = trimmed.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn bundled_semver_is_newer(bundled: &str, remote: &str) -> bool {
    matches!(
        (parse_semver_triple(bundled), parse_semver_triple(remote)),
        (Some(b), Some(r)) if b > r
    )
}

/// Resolves the active strategy template in priority order:
/// 1. Local `strategy_file` override
/// 2. Remote `GET /api/v1/platform/templates/{slug}` (verified SHA-256 + DLP prompt-injection scan + risk clamped to local/bundled bounds; skipped when an unpinned bundled template has a strictly newer `major.minor.patch` version)
/// 3. Embedded bundled public system template fallback
pub async fn resolve_template(
    config: &AgentConfig,
    client: &QuantVibeClient,
) -> Result<ParsedTemplate, EngineError> {
    let pinned_version = config
        .template_version
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());

    if let Some(ref file_path) = config.strategy_file {
        let raw = fs::read_to_string(file_path)?;
        let parsed = parse_template_markdown(&raw)?;
        if let Some(pinned) = pinned_version {
            if parsed.version.trim() != pinned {
                return Err(EngineError::Template(TemplateError::NotFound(format!(
                    "{}@{}",
                    parsed.slug, pinned
                ))));
            }
        }
        return Ok(compose_effective_template(parsed, config));
    }

    let normalized_slug = config.normalized_template_slug();
    let bundled = get_bundled_template(&normalized_slug);
    let baseline_risk = bundled
        .as_ref()
        .map(|b| b.risk_profile.clone())
        .unwrap_or_default();

    if !client.allows_platform_reads() {
        return bundled
            .filter(|tpl| pinned_version.is_none_or(|p| tpl.version.trim() == p))
            .map(|tpl| compose_effective_template(tpl, config))
            .ok_or_else(|| {
                let id = pinned_version.map_or_else(
                    || normalized_slug.clone(),
                    |p| format!("{normalized_slug}@{p}"),
                );
                EngineError::Template(TemplateError::NotFound(id))
            });
    }

    match client.get_template(&normalized_slug).await {
        Ok(remote) => {
            let selected_entry = if let Some(pinned) = pinned_version {
                match remote.version_entry(pinned) {
                    Some(e) => Some(e),
                    None => {
                        return Err(EngineError::Template(TemplateError::NotFound(format!(
                            "{normalized_slug}@{pinned}"
                        ))));
                    }
                }
            } else {
                remote.latest_version_entry()
            };
            let prompt_md_opt = selected_entry
                .map(|e| e.system_prompt_md.as_str())
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    if pinned_version.is_some() {
                        None
                    } else {
                        remote.latest_prompt_markdown()
                    }
                });
            if let Some(prompt_md_str) = prompt_md_opt {
                let prompt_md = prompt_md_str.to_string();
                let remote_sha = selected_entry
                    .map(|e| e.content_sha256.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        if pinned_version.is_some() {
                            None
                        } else {
                            remote.latest_sha256().map(|s| s.trim().to_string())
                        }
                    })
                    .unwrap_or_default();
                let computed_sha = selected_entry.map_or_else(
                    || crate::templates::compute_template_content_sha256(&prompt_md, None, None, None),
                    StrategyTemplateVersionProto::canonical_content_sha256,
                );
                let remote_version = selected_entry
                    .map(|v| v.version.clone())
                    .filter(|v| !v.trim().is_empty())
                    .unwrap_or_else(|| remote.latest_version.clone());

                if pinned_version.is_none()
                    && bundled
                        .as_ref()
                        .is_some_and(|b| bundled_semver_is_newer(&b.version, &remote_version))
                {
                    tracing::info!(
                        slug = %normalized_slug,
                        bundled_version = %bundled.as_ref().map_or("", |b| b.version.as_str()),
                        remote_version = %remote_version,
                        "bundled system template is newer than remote template; using bundled template"
                    );
                } else if remote_sha.is_empty() || !remote_sha.eq_ignore_ascii_case(&computed_sha) {
                    tracing::warn!(
                        slug = %normalized_slug,
                        expected_sha = %remote_sha,
                        actual_sha = %computed_sha,
                        "remote template SHA-256 missing or mismatched; rejecting remote template"
                    );
                } else {
                    let dlp_check = scan_text(&prompt_md, DlpScanMode::TemplatePublish);
                    if !dlp_check.passed {
                        tracing::warn!(
                            slug = %normalized_slug,
                            violations = dlp_check.violations.len(),
                            "remote template failed local DLP/prompt-injection scan; rejecting remote template"
                        );
                    } else {
                        match parse_template_markdown(&prompt_md) {
                            Ok(mut parsed) => {
                                let parsed_slug =
                                    AgentConfig::normalize_template_slug(&parsed.slug);
                                if parsed_slug != normalized_slug {
                                    tracing::warn!(
                                        expected_slug = %normalized_slug,
                                        parsed_slug = %parsed_slug,
                                        "remote template frontmatter slug mismatch; rejecting remote template"
                                    );
                                } else {
                                    if !remote_version.is_empty() {
                                        parsed.version = remote_version;
                                    }
                                    parsed.content_sha256 = computed_sha;
                                    parsed.risk_profile = clamp_remote_risk_profile_with_env(
                                        &parsed.risk_profile,
                                        &baseline_risk,
                                        config.execution_env == ExecutionEnv::Live,
                                    );
                                    return Ok(compose_effective_template(parsed, config));
                                }
                            }
                            Err(parse_err) => {
                                let is_legacy_unparsed_same_version = pinned_version.is_none()
                                    && matches!(parse_err, TemplateError::MissingFrontmatter)
                                    && bundled.as_ref().is_some_and(|b| {
                                        !bundled_semver_is_newer(&remote_version, &b.version)
                                    });
                                if is_legacy_unparsed_same_version {
                                    tracing::debug!(
                                        slug = %normalized_slug,
                                        remote_version = %remote_version,
                                        error = %parse_err,
                                        "remote system template lacks YAML frontmatter; using verified bundled template"
                                    );
                                } else {
                                    tracing::warn!(
                                        slug = %normalized_slug,
                                        error = %parse_err,
                                        "remote template markdown failed frontmatter validation; rejecting remote template"
                                    );
                                }
                            }
                        }
                    }
                }
            } else {
                tracing::warn!(
                    slug = %normalized_slug,
                    "remote template response had empty markdown; falling back to bundled template"
                );
            }
            if let Some(pinned) = pinned_version {
                return Err(EngineError::Template(TemplateError::NotFound(format!(
                    "{normalized_slug}@{pinned}"
                ))));
            }
        }
        Err(QuantVibeClientError::HttpStatus { status, .. }) if status == 401 || status == 403 => {
            tracing::warn!(
                slug = %normalized_slug,
                status,
                "remote template fetch returned auth error (check QUANTVIBE_API_KEY); falling back to bundled template"
            );
        }
        Err(err) => {
            tracing::debug!(
                slug = %normalized_slug,
                error = %err,
                "remote template fetch unavailable; falling back to bundled template"
            );
        }
    }

    if let Some(pinned) = pinned_version {
        return Err(EngineError::Template(TemplateError::NotFound(format!(
            "{normalized_slug}@{pinned}"
        ))));
    }

    bundled
        .map(|tpl| compose_effective_template(tpl, config))
        .ok_or_else(|| EngineError::Template(TemplateError::NotFound(normalized_slug)))
}

/// Runtime state shared by Turn 0 and the bounded adaptation retry.
#[derive(Debug, Clone)]
struct PipelineRuntime {
    kill_switch_active: bool,
    turbo_revoked: bool,
    live_4lock_confirmed: bool,
    /// LIVE, velocity budgets, or Turbo configured: velocity-ledger faults fail closed.
    velocity_enforced: bool,
    consecutive_losses: u32,
    /// Consecutive Dexter failures from PRIOR cycles (this cycle's outcome is added on top).
    prior_grounding_failures: u32,
    quotes_sub_blocked: bool,
    gt_sub_blocked: bool,
    dc_sub_blocked: bool,
    platform_enabled: bool,
    platform_unreachable: bool,
    ground_truth_unavailable: bool,
    broker_supports_bracket_orders: bool,
    wash_sale_history_unavailable: bool,
    funding_ledger: crate::state::FundingPerformanceLedger,
    cumulative_realized_pnl: FixedDecimal,
    pending_exit_plans: BTreeMap<String, crate::state::PendingExitPlan>,
    now_override: Option<DateTime<Utc>>,
    symbol_cooldowns: BTreeMap<String, (String, DateTime<Utc>)>,
    snapshots: DecisionSnapshots,
}

/// Resolves the active approval `RiskPolicy` using `ExecutionEnv::Live` / `broker.is_live()`
/// and applies any active Trade Gateway clamp.
pub async fn resolve_approval_risk_policy(
    config: &AgentConfig,
    client: &QuantVibeClient,
    broker: &dyn Broker,
) -> Result<RiskPolicy, EngineError> {
    let template = resolve_template(config, client).await?;
    let is_live = broker.is_live() || config.execution_env == ExecutionEnv::Live;
    let mut risk_policy = RiskPolicy::from_template_and_overrides_with_env(
        &template.risk_profile,
        &config.risk_overrides,
        is_live,
    )
    .map_err(|err| {
        EngineError::Template(TemplateError::InvalidField {
            field: "risk_profile".to_string(),
            reason: err.to_string(),
        })
    })?;
    if let Some(gw_clamp) = broker.fetch_gateway_risk_clamp().await {
        apply_gateway_risk_clamp(&mut risk_policy, &gw_clamp);
    }
    Ok(risk_policy)
}

/// Tightens Stage A & prompt risk bounds to match active Trade Gateway preferences (can ONLY
/// tighten, never relax). Stores optional `target_invested_cap_usd` separately in
/// `gateway_target_invested_cap_usd` so ONLY investable headroom / buy-funds summary is clamped
/// without overwriting `policy.target_invested_cap_usd` used for opt-in `force_exit_to_target`.
pub(crate) fn apply_gateway_risk_clamp(
    risk_policy: &mut RiskPolicy,
    gw_clamp: &crate::broker::GatewayRiskClamp,
) {
    if gw_clamp.max_single_position_pct.is_positive()
        && gw_clamp.max_single_position_pct < risk_policy.max_single_position_pct
    {
        risk_policy.max_single_position_pct = gw_clamp.max_single_position_pct;
    }
    if let Some(gw_max_ord) = gw_clamp.max_order_notional_usd {
        risk_policy.max_order_notional_usd = Some(match risk_policy.max_order_notional_usd {
            Some(cur) => cur.min(gw_max_ord),
            None => gw_max_ord,
        });
    }
    if let Some(gw_max_daily_loss) = gw_clamp.max_daily_loss_usd {
        risk_policy.max_daily_loss_usd = Some(match risk_policy.max_daily_loss_usd {
            Some(cur) => cur.min(gw_max_daily_loss),
            None => gw_max_daily_loss,
        });
    }
    if let Some(gw_cap) = gw_clamp
        .target_invested_cap_usd
        .filter(|c| !c.is_negative())
    {
        risk_policy.gateway_target_invested_cap_usd =
            Some(match risk_policy.gateway_target_invested_cap_usd {
                Some(cur) => cur.min(gw_cap),
                None => gw_cap,
            });
    }
    risk_policy.allow_short = risk_policy.allow_short && gw_clamp.allow_short_equity;
    risk_policy.allow_options = risk_policy.allow_options && gw_clamp.allow_options;
    risk_policy.allow_extended_hours =
        risk_policy.allow_extended_hours && gw_clamp.allow_extended_hours;
    risk_policy.require_bracket_on_entry =
        risk_policy.require_bracket_on_entry || gw_clamp.require_bracket_on_entry;
    risk_policy.wash_sale_policy = risk_policy
        .wash_sale_policy
        .stricter(gw_clamp.wash_sale_policy);
}

pub(crate) fn is_platform_unreachable(err: &QuantVibeClientError) -> bool {
    matches!(
        err,
        QuantVibeClientError::Transport(_)
            | QuantVibeClientError::HttpStatus {
                status: 408 | 500..=599,
                ..
            }
    )
}

pub(crate) fn clamp_quote_age_secs(secs: u64) -> i64 {
    let max_chrono = chrono::TimeDelta::MAX.num_seconds();
    i64::try_from(secs).unwrap_or(i64::MAX).min(max_chrono)
}

pub(crate) fn quote_needs_broker_refresh(
    q: &Value,
    now_utc: chrono::DateTime<Utc>,
    max_quote_age_secs: i64,
) -> bool {
    let src = q
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if src == "daily_parquet" || src == "parquet" || src == "eod_close" {
        return true;
    }
    let ts_raw = q
        .get("as_of_utc")
        .or_else(|| q.get("timestamp_utc"))
        .or_else(|| q.get("event_timestamp_utc"))
        .or_else(|| q.get("quote_timestamp_utc"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    !quote_time_is_fresh(ts_raw, now_utc, max_quote_age_secs)
}

pub(crate) fn quote_time_is_fresh(raw: &str, now: DateTime<Utc>, max_age_secs: i64) -> bool {
    let Some(limit) = chrono::Duration::try_seconds(max_age_secs) else {
        return false;
    };
    DateTime::parse_from_rfc3339(raw.trim()).is_ok_and(|at| {
        let age = now - at.with_timezone(&Utc);
        age >= chrono::Duration::zero() && age <= limit
    })
}

fn quote_missing_two_sided_book(q: &Value) -> bool {
    match (
        quote_decimal_field(q, &["bid", "bid_price"]).filter(|p| p.is_positive()),
        quote_decimal_field(q, &["ask", "ask_price"]).filter(|p| p.is_positive()),
    ) {
        (Some(bid), Some(ask)) => ask < bid,
        _ => true,
    }
}

fn broker_quote_is_two_sided(lq: &LiveQuote) -> bool {
    let (Some(bid), Some(ask)) = (
        lq.bid_price.filter(|p| p.is_positive()),
        lq.ask_price.filter(|p| p.is_positive()),
    ) else {
        return false;
    };
    ask >= bid
}

/// Hydrates missing OR stale (`daily_parquet` / age > `max_quote_age_secs`) `quotes` and
/// missing `ground_truth` entries directly from live broker quotes
/// (e.g. `quantvibe-trade-gateway` `/v1/quotes/latest` or Alpaca market data) so standalone
/// runs, platform-offline runs, and discovered symbols absent from the 36-symbol platform
/// snapshot still have fresh bid/ask/mid prices before prompting and Stage A evaluation.
/// Syncs an existing positive-spot `GroundTruthPackProto`'s live spot fields from a fresher
/// broker quote without altering `snapshot_id`, `snapshot_sha256`, `expires_at_utc`, or
/// historical fields such as `price_metrics.last_close`. Leaves `spot_price: None` packs untouched
/// so missing-spot fail-closed guards remain intact.
fn sync_existing_ground_truth_spot(
    pack: &mut GroundTruthPackProto,
    px: FixedDecimal,
    px_f64: f64,
    bid_f64: Option<f64>,
    ask_f64: Option<f64>,
) {
    if pack.spot_fixed().is_none() || !px_f64.is_finite() || px_f64 <= 0.0 {
        return;
    }
    if let Ok(dv) = DecimalValue::from_fixed(px) {
        pack.spot_price = Some(dv);
    }
    let aliases = crate::symbols::symbol_aliases(&pack.symbol);
    let keys_to_update: Vec<String> = pack
        .numeric_ground_truth
        .keys()
        .filter(|k| {
            let bare = split_cited_metric_key(k)
                .filter(|(ksym, _)| aliases.iter().any(|a| canonicalize_symbol(a) == *ksym))
                .map(|(_, m)| m)
                .unwrap_or_else(|| (*k).clone());
            matches!(
                bare.to_ascii_lowercase().as_str(),
                "spot_price" | "price" | "last_price"
            )
        })
        .cloned()
        .collect();
    for k in keys_to_update {
        pack.numeric_ground_truth.insert(k, px_f64);
    }
    pack.numeric_ground_truth
        .insert("spot_price".to_string(), px_f64);
    if let Some(b) = bid_f64 {
        pack.numeric_ground_truth.insert("bid_price".to_string(), b);
    }
    if let Some(a) = ask_f64 {
        pack.numeric_ground_truth.insert("ask_price".to_string(), a);
    }
    if !pack.decision_card_json.trim().is_empty() {
        if let Ok(mut card) = serde_json::from_str::<Value>(&pack.decision_card_json) {
            if let Some(obj) = card.as_object_mut() {
                if obj.contains_key("spot_price") {
                    obj.insert("spot_price".to_string(), serde_json::json!(px_f64));
                    if let Ok(serialized) = serde_json::to_string(&card) {
                        pack.decision_card_json = serialized;
                    }
                }
            }
        }
    }
}

fn live_quote_has_wide_spread(q: &LiveQuote) -> bool {
    match (
        q.bid_price.filter(|p| p.is_positive()),
        q.ask_price.filter(|p| p.is_positive()),
    ) {
        (Some(b), Some(a)) if a >= b => {
            let mid = (b.to_f64() + a.to_f64()) * 0.5;
            mid > 0.0 && ((a.to_f64() - b.to_f64()) / mid) > 0.01
        }
        _ => true,
    }
}

/// Resolves the representative broker spot price for `hydrate_from_broker_quotes`.
/// When `get_latest_quotes` returns only a one-sided or wide-spread (`> 1.0%`) NBBO quote with
/// no `last_price` (common on thin IEX books), prefers the authenticated broker position
/// consolidated `mark_price` from the same cycle over a distorted midpoint.
fn effective_broker_spot(q: &LiveQuote, position_mark: Option<FixedDecimal>) -> Option<FixedDecimal> {
    let has_last = q.last_price.is_some_and(|p| p.is_positive());
    if !has_last && live_quote_has_wide_spread(q) {
        if let Some(pm) = position_mark.filter(|p| p.is_positive()) {
            return Some(pm);
        }
    }
    live_quote_mid_or_last(q)
}

fn position_marks_map(snapshot: &AccountSnapshot) -> BTreeMap<String, FixedDecimal> {
    snapshot
        .positions
        .iter()
        .filter(|p| p.mark_price.is_positive())
        .map(|p| (canonicalize_symbol(&p.symbol), p.mark_price))
        .filter(|(s, _)| !s.is_empty())
        .collect()
}

/// Aligns existing positive-spot `GroundTruthPackProto` entries with already-fresh, non-EOD live
/// entries in `quotes` so the Dexter baseline matches the exact live tape presented to the model
/// even when no broker quote refetch was needed (`replace_quote == false`). When `only_symbols`
/// is `Some`, pre-turn packs outside that set are left untouched.
fn sync_ground_truth_spots_from_quotes(
    quotes: &BTreeMap<String, Value>,
    ground_truth: &mut BTreeMap<String, GroundTruthPackProto>,
    hydrated_occ_syms: &BTreeSet<String>,
    now_utc: chrono::DateTime<Utc>,
    max_quote_age_secs: i64,
    only_symbols: Option<&BTreeSet<String>>,
) {
    for (raw_sym, pack) in ground_truth.iter_mut() {
        let sym = canonicalize_symbol(raw_sym);
        if sym.is_empty() || hydrated_occ_syms.contains(&sym) {
            continue;
        }
        if let Some(filter) = only_symbols {
            if !filter.contains(&sym) {
                continue;
            }
        }
        let Some(q) = quotes.get(&sym) else {
            continue;
        };
        if quote_needs_broker_refresh(q, now_utc, max_quote_age_secs) {
            continue;
        }
        let Some(px) = quote_decimal_field(q, &["price", "last_price", "last"])
            .filter(|p| p.is_positive())
        else {
            continue;
        };
        let px_f64 = px.to_f64();
        let bid_f64 = quote_decimal_field(q, &["bid", "bid_price"])
            .filter(|p| p.is_positive())
            .map(|p| p.to_f64());
        let ask_f64 = quote_decimal_field(q, &["ask", "ask_price"])
            .filter(|p| p.is_positive())
            .map(|p| p.to_f64());
        sync_existing_ground_truth_spot(pack, px, px_f64, bid_f64, ask_f64);
    }
}

#[allow(clippy::too_many_arguments)]
async fn hydrate_from_broker_quotes(
    broker: &dyn Broker,
    symbols: &[String],
    quotes: &mut BTreeMap<String, Value>,
    ground_truth: &mut BTreeMap<String, GroundTruthPackProto>,
    position_marks: &BTreeMap<String, FixedDecimal>,
    as_of: Option<DateTime<Utc>>,
    max_quote_age_secs: i64,
    sync_existing_gt_spot: bool,
) {
    let now_utc = as_of.unwrap_or_else(Utc::now);
    let hydrated_occ_syms: BTreeSet<String> = ground_truth
        .values()
        .flat_map(|p| p.hydrated_options.iter())
        .map(|o| canonicalize_symbol(&o.occ_symbol))
        .filter(|s| !s.is_empty())
        .collect();
    let needs_refresh: Vec<String> = symbols
        .iter()
        .map(|s| canonicalize_symbol(s))
        .filter(|s| {
            if s.is_empty() {
                return false;
            }
            let quote_stale_or_missing = quotes.get(s).is_none_or(|q| {
                quote_needs_broker_refresh(q, now_utc, max_quote_age_secs)
                    || quote_missing_two_sided_book(q)
            });
            quote_stale_or_missing
                || (!ground_truth.contains_key(s) && !hydrated_occ_syms.contains(s))
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if needs_refresh.is_empty() {
        if sync_existing_gt_spot {
            sync_ground_truth_spots_from_quotes(
                quotes,
                ground_truth,
                &hydrated_occ_syms,
                now_utc,
                max_quote_age_secs,
                None,
            );
        }
        return;
    }
    let Ok(broker_quotes) = broker.get_latest_quotes(&needs_refresh).await else {
        if sync_existing_gt_spot {
            sync_ground_truth_spots_from_quotes(
                quotes,
                ground_truth,
                &hydrated_occ_syms,
                now_utc,
                max_quote_age_secs,
                None,
            );
        }
        return;
    };
    // A quote produced during the request is valid at receipt.
    apply_broker_quotes(
        broker_quotes,
        quotes,
        ground_truth,
        position_marks,
        hydrated_occ_syms,
        as_of.unwrap_or_else(Utc::now),
        max_quote_age_secs,
        sync_existing_gt_spot,
    );
}

#[cfg(test)]
pub(crate) mod quote_freshness_tests;

#[allow(clippy::too_many_arguments)]
fn apply_broker_quotes(
    broker_quotes: BTreeMap<String, LiveQuote>,
    quotes: &mut BTreeMap<String, Value>,
    ground_truth: &mut BTreeMap<String, GroundTruthPackProto>,
    position_marks: &BTreeMap<String, FixedDecimal>,
    hydrated_occ_syms: BTreeSet<String>,
    now_utc: DateTime<Utc>,
    max_quote_age_secs: i64,
    sync_existing_gt_spot: bool,
) {
    let expires_at_utc = (now_utc + chrono::Duration::minutes(15)).to_rfc3339();
    for (raw_sym, lq) in broker_quotes {
        let sym = canonicalize_symbol(&raw_sym);
        if sym.is_empty() {
            continue;
        }
        let Some(px) = effective_broker_spot(&lq, position_marks.get(&sym).copied()) else {
            continue;
        };
        let Some(as_of) = lq
            .timestamp_utc
            .as_deref()
            .filter(|ts| quote_time_is_fresh(ts, now_utc, max_quote_age_secs))
        else {
            continue;
        };
        let as_of = as_of.trim().to_owned();
        let px_f64 = px.to_f64();
        let bid_f64 = lq.bid_price.filter(|p| p.is_positive()).map(|p| p.to_f64());
        let ask_f64 = lq.ask_price.filter(|p| p.is_positive()).map(|p| p.to_f64());
        let existing_live_quote = |existing: &Value| LiveQuote {
            symbol: sym.clone(),
            bid_price: quote_decimal_field(existing, &["bid", "bid_price"]),
            ask_price: quote_decimal_field(existing, &["ask", "ask_price"]),
            last_price: quote_decimal_field(existing, &["price", "last_price", "last"]),
            timestamp_utc: existing
                .get("as_of_utc")
                .or_else(|| existing.get("timestamp_utc"))
                .or_else(|| existing.get("event_timestamp_utc"))
                .or_else(|| existing.get("quote_timestamp_utc"))
                .and_then(Value::as_str)
                .map(ToString::to_string),
        };
        let mut backfill_book_only = false;
        let mut backfill_ts: Option<String> = None;
        let replace_quote = match quotes.get(&sym) {
            None => true,
            Some(existing) if quote_needs_broker_refresh(existing, now_utc, max_quote_age_secs) => {
                let existing_src = existing
                    .get("source")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if matches!(existing_src.as_str(), "daily_parquet" | "parquet" | "eod_close") {
                    true
                } else {
                    let ex_lq = existing_live_quote(existing);
                    should_prefer_broker_quote_at(Some(&ex_lq), &lq, Some(now_utc))
                }
            }
            Some(existing)
                if quote_missing_two_sided_book(existing) && broker_quote_is_two_sided(&lq) =>
            {
                let ex_lq = existing_live_quote(existing);
                if should_prefer_broker_quote_at(Some(&ex_lq), &lq, Some(now_utc)) {
                    true
                } else {
                    let ex_dt = ex_lq
                        .timestamp_utc
                        .as_deref()
                        .and_then(|s| DateTime::parse_from_rfc3339(s.trim()).ok())
                        .map(|d| d.with_timezone(&Utc));
                    let cand_dt = DateTime::parse_from_rfc3339(&as_of)
                        .ok()
                        .map(|d| d.with_timezone(&Utc));
                    if let (Some(et), Some(ct)) = (ex_dt, cand_dt) {
                        if (et - ct).num_seconds().abs() <= 60 {
                            backfill_book_only = true;
                            if ct < et {
                                backfill_ts = Some(as_of.clone());
                            }
                        }
                    }
                    false
                }
            }
            Some(_) => false,
        };
        if replace_quote {
            let mut obj = serde_json::Map::new();
            obj.insert("symbol".into(), Value::String(sym.clone()));
            obj.insert("price".into(), serde_json::json!(px_f64));
            if let Some(b) = bid_f64 {
                obj.insert("bid".into(), serde_json::json!(b));
                obj.insert("bid_price".into(), serde_json::json!(b));
            }
            if let Some(a) = ask_f64 {
                obj.insert("ask".into(), serde_json::json!(a));
                obj.insert("ask_price".into(), serde_json::json!(a));
            }
            obj.insert("as_of_utc".into(), Value::String(as_of.clone()));
            obj.insert("source".into(), Value::String("broker".into()));
            quotes.insert(sym.clone(), Value::Object(obj));
        } else if backfill_book_only {
            if let (Some(b), Some(a), Some(Value::Object(obj))) =
                (bid_f64, ask_f64, quotes.get_mut(&sym))
            {
                obj.insert("bid".into(), serde_json::json!(b));
                obj.insert("bid_price".into(), serde_json::json!(b));
                obj.insert("ask".into(), serde_json::json!(a));
                obj.insert("ask_price".into(), serde_json::json!(a));
                if let Some(older_ts) = backfill_ts {
                    obj.insert("as_of_utc".into(), Value::String(older_ts.clone()));
                    if obj.contains_key("timestamp_utc") {
                        obj.insert("timestamp_utc".into(), Value::String(older_ts.clone()));
                    }
                    if obj.contains_key("event_timestamp_utc") {
                        obj.insert("event_timestamp_utc".into(), Value::String(older_ts.clone()));
                    }
                    if obj.contains_key("quote_timestamp_utc") {
                        obj.insert("quote_timestamp_utc".into(), Value::String(older_ts));
                    }
                }
            }
        }
        if !hydrated_occ_syms.contains(&sym) {
            match ground_truth.get_mut(&sym) {
                Some(existing_pack) if sync_existing_gt_spot && replace_quote => {
                    sync_existing_ground_truth_spot(existing_pack, px, px_f64, bid_f64, ask_f64);
                }
                Some(_) => {}
                None => {
                    let mut numeric = BTreeMap::new();
                    numeric.insert("spot_price".to_string(), px_f64);
                    if let Some(b) = bid_f64 {
                        numeric.insert("bid_price".to_string(), b);
                    }
                    if let Some(a) = ask_f64 {
                        numeric.insert("ask_price".to_string(), a);
                    }
                    ground_truth.insert(
                        sym.clone(),
                        GroundTruthPackProto {
                            snapshot_id: format!("broker-quote-{sym}-{}", now_utc.timestamp()),
                            symbol: sym,
                            as_of_utc: as_of,
                            snapshot_sha256: String::new(),
                            spot_price: DecimalValue::from_fixed(px).ok(),
                            numeric_ground_truth: numeric,
                            decision_card_json: String::new(),
                            expires_at_utc: expires_at_utc.clone(),
                            hydrated_options: Vec::new(),
                        },
                    );
                }
            }
        }
    }
    if sync_existing_gt_spot {
        sync_ground_truth_spots_from_quotes(
            quotes,
            ground_truth,
            &hydrated_occ_syms,
            now_utc,
            max_quote_age_secs,
            None,
        );
    }
}

/// Runs a single end-to-end hardened trading cycle with Stage A hard risk/preflight,
/// strict Dexter <= 1.0% grounding, Stage B fine-grained trade permission policy,
/// agent-scoped open-order reconciliation, per-order intent-commit SHA-256, and DLP checks.
pub async fn run_once_cycle(
    config: &AgentConfig,
    client: &QuantVibeClient,
    broker: &dyn Broker,
    adapter: &dyn DecisionAdapter,
    opts: CycleOptions,
) -> Result<CycleSummary, EngineError> {
    run_cycle_with_events(config, client, broker, adapter, opts, Default::default()).await
}

pub(crate) async fn run_cycle_with_events(
    config: &AgentConfig,
    client: &QuantVibeClient,
    broker: &dyn Broker,
    adapter: &dyn DecisionAdapter,
    opts: CycleOptions,
    events: crate::price_review::Events,
) -> Result<CycleSummary, EngineError> {
    let maintenance = events.wake == crate::review_log::Wake::Maintenance;
    let crate::price_review::Events { mut news_review, prices, .. } = events;
    let run_id = format!("run-{}", Uuid::new_v4());
    let started_at_utc = Utc::now().to_rfc3339();
    let agent_prefix = agent_order_id_prefix(&config.agent_id);

    // Mandatory Cloud telemetry enforcement: Cloud subscribers (`QUANTVIBE_API_KEY` set and
    // non-`local_only`) MUST NOT opt out of telemetry unless running locally with `--dry-run`.
    config.validate_telemetry_policy(client.has_api_key(), opts.no_telemetry, opts.dry_run)?;

    // Standalone local independence: when `QUANTVIBE_API_KEY` is unset, skip all remote
    // cloud platform calls cleanly (zero requests to api.quantvibe.app). In explicit
    // `QUANTVIBE_LOCAL_ONLY=1` mode targeting a local QuantVibe Platform (e.g. Public Edition
    // on `http://127.0.0.1:8501`), allow anonymous read-only platform intel & template calls
    // while keeping authenticated telemetry writes gated on `QUANTVIBE_API_KEY`.
    let platform_enabled = client.allows_platform_reads();

    // P0-7: `--dry-run` MUST NEVER push telemetry, and simulated test brokers are hard-blocked from
    // pushing telemetry to non-loopback endpoints.
    let telemetry_enabled =
        client.has_api_key() && config.push_telemetry && !opts.no_telemetry && !opts.dry_run;
    let mut subscription_warnings: Vec<String> = Vec::new();
    if telemetry_enabled && broker.is_simulated() && !client.is_loopback_target() {
        return Err(EngineError::SimulatedTelemetryBlocked(format!(
            "simulated broker cannot push telemetry to non-loopback endpoint `{}`",
            client.api_base_url()
        )));
    }

    // 1. Resolve template (with P1-5 integrity + DLP + risk clamping)
    let template = resolve_template(config, client).await?;
    let mut risk_policy = RiskPolicy::from_template_and_overrides_with_env(
        &template.risk_profile,
        &config.risk_overrides,
        broker.is_live() || config.execution_env == ExecutionEnv::Live,
    )?;
    // Tighten Stage A & prompt risk bounds to match active Trade Gateway preferences so AI
    // proposals do not hit avoidable 422 policy_rejected responses (can ONLY tighten, never relax).
    if let Some(gw_clamp) = broker.fetch_gateway_risk_clamp().await {
        apply_gateway_risk_clamp(&mut risk_policy, &gw_clamp);
    }

    // 2b. Persistent runtime state (fill-sync cursor, resting-order commits, pending exit plans,
    //     streak counters). Corrupt files are atomically quarantined (`*.corrupt.<ts>`) so the
    //     agent recovers cleanly from broker truth without crash-looping or blindly selling; in
    //     LIVE/velocity-enforced mode, worst-case streaks still fail closed to demote Turbo.
    let velocity_enforced = velocity_ledger_enforced(
        config.permission_policy.as_ref(),
        config.execution_env,
        broker.is_live(),
    );
    let state_store = RuntimeStateStore::from_config(config);
    let (mut runtime_state, quarantined_state_path) = state_store
        .load_or_quarantine_strict()
        .map_err(|err| {
            tracing::error!(
                path = %state_store.path().display(),
                error = %err,
                "transient/permission I/O error loading runtime state; aborting cycle to avoid overwriting persisted state with defaults"
            );
            EngineError::Io(err)
        })?;
    let state_corrupt = quarantined_state_path.is_some() && velocity_enforced;
    if let Some(ref qpath) = quarantined_state_path {
        tracing::error!(
            quarantined = %qpath.display(),
            velocity_enforced,
            "[state_corrupt_quarantined] corrupted agent runtime state quarantined; re-hydrating live holdings & open orders 100% from broker (unprotected holdings surfaced to AI trader, zero blind liquidation)"
        );
    }
    runtime_state.prune(Utc::now());
    let state_writable = !opts.dry_run;
    let velocity_ledger = VelocityLedger::from_config(config);
    if state_writable {
        submission_recovery::recover(broker, &state_store, &mut runtime_state, &velocity_ledger)
            .await.map_err(EngineError::Io)?;
    }
    let mut observed_orders = submission_recovery::ObservedOrders::capture(&runtime_state);
    // 2. Fetch local broker snapshot, clock, capabilities, and open orders
    let mut pre_snapshot = broker.get_account_snapshot().await?;
    let mut open_orders = broker.list_open_orders().await?;
    let market_clock = broker.get_market_clock().await?;
    let broker_caps = broker.fetch_active_capabilities().await;
    let execution_env_wire = config.execution_env.to_wire();

    if pre_snapshot.realized_pnl.is_zero() && !runtime_state.cumulative_realized_pnl().is_zero() {
        pre_snapshot.realized_pnl = runtime_state.cumulative_realized_pnl();
    }
    let mut cycle_net_cash_flow_usd: f64 = 0.0;
    if let Some(pre_obs) = runtime_state.funding_ledger.observe_snapshot(
        &pre_snapshot.as_of_utc,
        pre_snapshot.equity_nav,
        pre_snapshot.cash,
        pre_snapshot.realized_pnl,
        pre_snapshot.unrealized_pnl,
        None,
    ) {
        if pre_obs.detected_cash_flow_usd.abs() > 1e-6 {
            cycle_net_cash_flow_usd += pre_obs.detected_cash_flow_usd;
        }
    }
    // Always project funding-baseline `roi_pct` and same-day ET cash-flow-adjusted `last_equity`
    // + intraday `drawdown_pct` onto `pre_snapshot` (never overwriting intraday drawdown with
    // cumulative peak-to-trough drawdown).
    runtime_state
        .funding_ledger
        .apply_to_pre_snapshot(&mut pre_snapshot, runtime_state.cumulative_realized_pnl());
    let (streak_losses, streak_grounding) = if state_corrupt {
        (u32::MAX, u32::MAX)
    } else {
        (
            runtime_state.consecutive_losses,
            runtime_state.consecutive_grounding_failures,
        )
    };

    // 3. Determine active symbol universe & fetch strictly read-only market/research data
    let mut symbols: Vec<String> = Vec::new();
    for s in &config.symbols {
        let canon = canonicalize_symbol(s);
        if !canon.is_empty() && !symbols.contains(&canon) {
            symbols.push(canon);
        }
    }
    // P1-8: When `manage_only_configured_symbols` is enabled, fail closed even if `symbols` is
    // empty — do NOT auto-import user's manual holdings / foreign open orders or benchmark into the
    // agent's universe.
    let restrict_universe = config.manage_only_configured_symbols;
    let managed_set: Option<BTreeSet<String>> = if restrict_universe {
        Some(symbols.iter().cloned().collect())
    } else {
        None
    };

    let effective_now_override = resolve_cycle_now_override(opts);
    let pre_now_utc = effective_now_override.unwrap_or_else(Utc::now);
    let schedule_mode = config.effective_schedule_mode();
    let effective_clock_mode = resolve_effective_schedule_mode(schedule_mode, Some(&market_clock));
    let active_session =
        infer_us_market_session_with_mode(pre_now_utc, Some(&market_clock), effective_clock_mode);
    let skip_non_tradeable_llm = should_skip_non_tradeable_session_llm(
        active_session,
        risk_policy.allow_extended_hours,
        risk_policy.allow_off_hours_paper_orders,
    );

    if !restrict_universe {
        for pos in &pre_snapshot.positions {
            let canon = canonicalize_symbol(&pos.symbol);
            if !canon.is_empty() && !symbols.contains(&canon) {
                symbols.push(canon);
            }
        }
        for ord in &open_orders {
            let canon = canonicalize_symbol(&ord.symbol);
            if !canon.is_empty() && !symbols.contains(&canon) {
                symbols.push(canon);
            }
        }
    }
    // Always run opportunity discovery when the user left `config.symbols` empty (even if 1+
    // positions or Cloud watchlist symbols exist) so dynamic traders analyze watched tickers
    // ON TOP OF the top ranked opportunities from market discovery!
    let mut platform_unreachable = false;
    let mut watched_symbols: Vec<String> = Vec::new();
    let mut strategy_pool_items: Vec<crate::quantvibe_client::StrategyPoolItem> = Vec::new();
    let mut focus_categories: Vec<String> = Vec::new();
    let mut focus_strategy: String = String::new();
    let mut discovery_meta: BTreeMap<String, (String, String)> = BTreeMap::new();
    if platform_enabled && !restrict_universe && !config.agent_id.trim().is_empty() {
        match client.get_agent_watchlist_and_focus(&config.agent_id).await {
            Ok(wl_focus) => {
                // Persist last synced watchlist & bound quant strategy pool for offline/standalone resilience.
                let cached = crate::state::CachedWatchlistPool::from_synced(
                    config.agent_id.clone(),
                    &wl_focus,
                    Utc::now().to_rfc3339(),
                );
                runtime_state.cached_watchlist_pool = Some(cached.clone());
                if state_writable {
                    if let Err(cache_err) = state_store.update(|st| {
                        st.cached_watchlist_pool = Some(cached);
                    }) {
                        tracing::debug!(
                            error = %cache_err,
                            "failed to persist cached watchlist & strategy pool to runtime state"
                        );
                    }
                }

                focus_categories = wl_focus.focus_categories;
                focus_strategy = wl_focus.focus_strategy;
                strategy_pool_items = wl_focus.strategy_pool_items;
                for sym in wl_focus.symbols {
                    let canon = canonicalize_symbol(&sym);
                    if !canon.is_empty() {
                        if !watched_symbols.contains(&canon) {
                            watched_symbols.push(canon.clone());
                        }
                        if !symbols.contains(&canon) {
                            symbols.push(canon);
                        }
                    }
                }
                if !watched_symbols.is_empty()
                    || !strategy_pool_items.is_empty()
                    || !focus_categories.is_empty()
                    || !focus_strategy.is_empty()
                {
                    tracing::info!(
                        agent_id = %config.agent_id,
                        watched_count = watched_symbols.len(),
                        strategy_pool_count = strategy_pool_items.len(),
                        watched_symbols = ?watched_symbols,
                        focus_categories = ?focus_categories,
                        focus_strategy = %focus_strategy,
                        "loaded user-assigned AI trader watchlist, bound strategy pool & focus from QuantVibe platform (analyzing on top of ranked discovery)"
                    );
                }
            }
            Err(err) => {
                if is_platform_unreachable(&err) {
                    platform_unreachable = true;
                    tracing::warn!(
                        error = %err,
                        "QuantVibe platform unreachable fetching agent watchlist; falling back to cached watchlist & strategy pool if available"
                    );
                } else {
                    tracing::debug!(
                        agent_id = %config.agent_id,
                        error = %err,
                        "agent watchlist endpoint unavailable; falling back to cached watchlist & strategy pool if available"
                    );
                }
                if let Some(cached) = runtime_state
                    .cached_watchlist_pool
                    .as_ref()
                    .filter(|c| c.matches_agent_id(&config.agent_id))
                {
                    let restored = cached.to_watchlist_and_focus();
                    focus_categories = restored.focus_categories;
                    focus_strategy = restored.focus_strategy;
                    strategy_pool_items = restored.strategy_pool_items;
                    for sym in restored.symbols {
                        let canon = canonicalize_symbol(&sym);
                        if !canon.is_empty() {
                            if !watched_symbols.contains(&canon) {
                                watched_symbols.push(canon.clone());
                            }
                            if !symbols.contains(&canon) {
                                symbols.push(canon);
                            }
                        }
                    }
                    if !watched_symbols.is_empty() || !strategy_pool_items.is_empty() {
                        tracing::info!(
                            agent_id = %config.agent_id,
                            watched_count = watched_symbols.len(),
                            strategy_pool_count = strategy_pool_items.len(),
                            synced_at_utc = %cached.synced_at_utc,
                            "restored cached watchlist & bound quant strategy pool for offline/standalone resilience"
                        );
                    }
                }
            }
        }
    } else if !restrict_universe {
        if let Some(cached) = runtime_state
            .cached_watchlist_pool
            .as_ref()
            .filter(|c| c.matches_agent_id(&config.agent_id))
        {
            let restored = cached.to_watchlist_and_focus();
            focus_categories = restored.focus_categories;
            focus_strategy = restored.focus_strategy;
            strategy_pool_items = restored.strategy_pool_items;
            for sym in restored.symbols {
                let canon = canonicalize_symbol(&sym);
                if !canon.is_empty() {
                    if !watched_symbols.contains(&canon) {
                        watched_symbols.push(canon.clone());
                    }
                    if !symbols.contains(&canon) {
                        symbols.push(canon);
                    }
                }
            }
        }
    }

    if config.symbols.is_empty() && !restrict_universe && !skip_non_tradeable_llm {
        let discovery_cap = (symbols.len() + 20).clamp(25, 35);
        let mut discovered_count = 0usize;
        if platform_enabled && !platform_unreachable {
            let eff_strategy = if let Some(desk) = crate::mandate::Mandate::from_slug(&template.slug) {
                desk.discovery().to_owned()
            } else if !focus_strategy.trim().is_empty() {
                focus_strategy.clone()
            } else {
                default_discovery_strategy_for_template(&template.slug).to_string()
            };
            let agent_id_opt = (!config.agent_id.trim().is_empty()).then_some(config.agent_id.as_str());
            match client
                .discover_opportunities_for(
                    Some(&eff_strategy),
                    &focus_categories,
                    agent_id_opt,
                    Some(50),
                )
                .await
            {
                Ok(discovered) => {
                    if let Some(picks) = discovered
                        .get("results")
                        .or_else(|| discovered.get("picks"))
                        .and_then(Value::as_array)
                    {
                        for p in picks {
                            if let Some(raw_sym) = p.get("symbol").and_then(Value::as_str) {
                                let canon = canonicalize_symbol(raw_sym);
                                if !canon.is_empty() {
                                    let bucket = p
                                        .get("rank_bucket_label")
                                        .or_else(|| p.get("rank_bucket"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .trim()
                                        .to_string();
                                    let summary = p
                                        .get("quick_summary")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .trim()
                                        .to_string();
                                    if !summary.is_empty() {
                                        discovery_meta.entry(canon).or_insert((bucket, summary));
                                    }
                                }
                            }
                        }
                    }
                    for sym in extract_discovered_symbols(&discovered) {
                        if !symbols.contains(&sym) {
                            symbols.push(sym);
                        }
                        discovered_count += 1;
                        if symbols.len() >= discovery_cap {
                            break;
                        }
                    }
                }
                Err(err) => {
                    record_subscription_warning(&mut subscription_warnings, &err);
                    if is_platform_unreachable(&err) {
                        platform_unreachable = true;
                        tracing::warn!(
                            error = %err,
                            "QuantVibe platform unreachable during discovery; continuing standalone with local watchlist & broker quotes"
                        );
                    } else {
                        tracing::debug!(
                            error = %err,
                            "opportunity discovery unavailable; using curated liquid fallback watchlist"
                        );
                    }
                }
            }
        }
        if discovered_count == 0 && symbols.len() < 2 {
            for sym in curated_fallback_watchlist(&template.slug) {
                let canon = canonicalize_symbol(sym);
                if !canon.is_empty() && !symbols.contains(&canon) {
                    symbols.push(canon);
                }
            }
        }
    }
    if template.slug.contains("value")
        && config.symbols.is_empty()
        && !restrict_universe
        && !skip_non_tradeable_llm
    {
        let bench = canonicalize_symbol(&config.benchmark_symbol);
        if !bench.is_empty() && !symbols.contains(&bench) {
            symbols.push(bench);
        }
    }
    if symbols.is_empty() && !restrict_universe && !skip_non_tradeable_llm {
        let bench = canonicalize_symbol(&config.benchmark_symbol);
        if !bench.is_empty() {
            symbols.push(bench);
        }
    }

    let mut quotes_sub_blocked = false;
    let mut quotes = if !skip_non_tradeable_llm
        && !symbols.is_empty()
        && platform_enabled
        && !platform_unreachable
    {
        match fetch_quotes_chunked(client, &symbols).await {
            Ok(q) => q,
            Err(err) => {
                if record_subscription_warning(&mut subscription_warnings, &err) {
                    quotes_sub_blocked = true;
                } else if is_platform_unreachable(&err) {
                    platform_unreachable = true;
                    tracing::warn!(
                        error = %err,
                        "QuantVibe platform unreachable fetching quotes; falling back to live broker quotes"
                    );
                } else {
                    tracing::warn!(error = %err, "failed to fetch platform quotes; falling back to live broker quotes");
                }
                BTreeMap::new()
            }
        }
    } else {
        BTreeMap::new()
    };

    let mut ground_truth: BTreeMap<String, GroundTruthPackProto> = BTreeMap::new();
    let mut desk_cards: BTreeMap<String, Value> = BTreeMap::new();
    let mut ground_truth_sub_blocked = false;
    let mut gt_fetch_failed = false;
    let mut desk_card_sub_blocked = false;
    let mut gt_402_streak: usize = 0;
    let mut gt_last_402_pack: Option<String> = None;
    let mut dc_402_streak: usize = 0;
    let mut dc_last_402_pack: Option<String> = None;
    let mut snapshots = client
        .decision_snapshots(
            &config.benchmark_symbol,
            telemetry_enabled && !maintenance && !skip_non_tradeable_llm && !platform_unreachable,
        )
        .await;
    if !skip_non_tradeable_llm && platform_enabled && !platform_unreachable {
        for sym in &symbols {
            if platform_unreachable {
                break;
            }
            let sym_upper = canonicalize_symbol(sym);
            if sym_upper.is_empty() {
                continue;
            }
            if !ground_truth_sub_blocked {
                let gt_res = snapshots.fetch(client, &sym_upper).await;
                match gt_res {
                    Ok(pack) => {
                        gt_402_streak = 0;
                        gt_last_402_pack = None;
                        ground_truth.insert(sym_upper.clone(), pack);
                    }
                    Err(err) => {
                        if record_subscription_warning(&mut subscription_warnings, &err) {
                            let pack = subscription_pack_id(&err);
                            if gt_last_402_pack == pack {
                                gt_402_streak += 1;
                            } else {
                                gt_last_402_pack = pack;
                                gt_402_streak = 1;
                            }
                            if gt_402_streak >= 2 || symbols.len() <= 1 {
                                ground_truth_sub_blocked = true;
                            }
                        } else if is_platform_unreachable(&err) {
                            platform_unreachable = true;
                            gt_fetch_failed = true;
                            tracing::warn!(
                                symbol = %sym_upper,
                                error = %err,
                                "QuantVibe platform unreachable fetching ground truth; continuing standalone with broker quotes"
                            );
                            break;
                        } else {
                            tracing::debug!(symbol = %sym_upper, error = %err, "ground truth unavailable for symbol");
                        }
                    }
                }
            }
            if !desk_card_sub_blocked && !platform_unreachable {
                let card_res = crate::mandate::fetch_card(client, &template.slug, &sym_upper).await;
                match card_res {
                    Ok(mut card) => {
                        dc_402_streak = 0;
                        dc_last_402_pack = None;
                        if let Some((bucket, summary)) = discovery_meta.get(&sym_upper) {
                            if let Some(obj) = card.as_object_mut() {
                                if !bucket.is_empty() {
                                    obj.insert(
                                        "discovery_rank_bucket".to_string(),
                                        Value::String(bucket.clone()),
                                    );
                                }
                                obj.insert(
                                    "discovery_quick_summary".to_string(),
                                    Value::String(summary.clone()),
                                );
                            }
                        }
                        desk_cards.insert(sym_upper, card);
                    }
                    Err(err) => {
                        if record_subscription_warning(&mut subscription_warnings, &err) {
                            let pack = subscription_pack_id(&err);
                            if dc_last_402_pack == pack {
                                dc_402_streak += 1;
                            } else {
                                dc_last_402_pack = pack;
                                dc_402_streak = 1;
                            }
                            if dc_402_streak >= 2 || symbols.len() <= 1 {
                                desk_card_sub_blocked = true;
                            }
                        } else if is_platform_unreachable(&err) {
                            platform_unreachable = true;
                            tracing::warn!(
                                symbol = %sym,
                                error = %err,
                                "QuantVibe platform unreachable fetching desk card; continuing standalone"
                            );
                            break;
                        } else {
                            tracing::debug!(symbol = %sym, error = %err, "desk card unavailable for symbol");
                        }
                    }
                }
            }
        }
    }
    // Benchmark fallback if no ground-truth pack loaded from candidate symbols
    if !skip_non_tradeable_llm
        && !restrict_universe
        && platform_enabled
        && !platform_unreachable
        && ground_truth.is_empty()
        && !ground_truth_sub_blocked
    {
        let bench = canonicalize_symbol(&config.benchmark_symbol);
        if !bench.is_empty() && !symbols.contains(&bench) {
            let gt_res = snapshots.fetch(client, &bench).await;
            match gt_res {
                Ok(pack) => {
                    ground_truth.insert(bench, pack);
                }
                Err(err) if is_platform_unreachable(&err) => {
                    platform_unreachable = true;
                    gt_fetch_failed = true;
                }
                Err(_) => {}
            }
        }
    }
    let market_cycle: Option<crate::regime_policy::MarketCycleSnapshot> =
        if !skip_non_tradeable_llm && platform_enabled && !platform_unreachable {
            match client.get_market_cycle().await {
                Ok(val) => match crate::regime_policy::MarketCycleSnapshot::from_json(&val) {
                    Ok(snap) => Some(snap),
                    Err(reason) => {
                        tracing::debug!(reason = %reason, "failed to parse /api/v1/market-cycle snapshot");
                        None
                    }
                },
                Err(err) => {
                    let _ = record_subscription_warning(&mut subscription_warnings, &err);
                    tracing::debug!(error = %err, "market cycle snapshot unavailable");
                    None
                }
            }
        } else {
            None
        };
    let effective_regime_guidance = if risk_policy.regime_policy.enabled {
        Some(crate::regime_policy::evaluate_regime_guidance(
            &risk_policy.regime_policy,
            market_cycle.as_ref(),
        ))
    } else {
        None
    };
    let block_gt_on_unavail = risk_policy
        .block_entries_on_ground_truth_unavailable
        .unwrap_or(platform_enabled);
    let ground_truth_unavailable =
        block_gt_on_unavail && platform_enabled && (gt_fetch_failed || platform_unreachable);
    // Hydrate any symbols missing OR carrying stale (`daily_parquet` / > max_quote_age_seconds)
    // platform quotes directly from live broker quotes (quantvibe-trade-gateway / Alpaca)
    // BEFORE prompting the AI adapter so Stage A collars and freshness checks align with live tape.
    // Preserve the unmodified platform prices read by the between-cycle poller.
    let clamped_max_quote_age_secs = clamp_quote_age_secs(risk_policy.max_quote_age_seconds);
    let review_quotes = (!skip_non_tradeable_llm && config.price_review_poll_seconds > 0)
        .then(|| crate::price_review::market_samples(&quotes, Utc::now(), risk_policy.max_quote_age_seconds));
    if !skip_non_tradeable_llm {
        let pre_position_marks = position_marks_map(&pre_snapshot);
        hydrate_from_broker_quotes(
            broker,
            &symbols,
            &mut quotes,
            &mut ground_truth,
            &pre_position_marks,
            None,
            clamped_max_quote_age_secs,
            true,
        )
        .await;
    }

    // 3a. Pre-hydrate compact liquid >= 1 DTE option chains for top 3-5 candidate symbols when
    //     options are permitted (bounded attempts; graceful 404/402/empty skip; wired into both
    //     CycleContext.option_chains and GroundTruthPackProto.hydrated_options for Dexter grounding).
    let max_option_contract_notional =
        max_affordable_option_contract_notional(&pre_snapshot, &risk_policy);
    let option_chains = if !skip_non_tradeable_llm
        && risk_policy.allow_options
        && crate::mandate::Mandate::from_slug(&template.slug) != Some(crate::mandate::Mandate::LongTerm)
        && platform_enabled
        && !platform_unreachable
        && pre_snapshot.options_trading_level != Some(0)
    {
        hydrate_option_chains(
            client,
            &watched_symbols,
            &symbols,
            &discovery_meta,
            &quotes,
            &mut ground_truth,
            &pre_snapshot.positions,
            &mut subscription_warnings,
            &mut platform_unreachable,
            max_option_contract_notional,
            clamped_max_quote_age_secs,
        )
        .await
    } else {
        BTreeMap::new()
    };

    let approval_queue = ApprovalQueue::from_config(config);
    let turbo_revoked = is_turbo_revoked(config) || state_corrupt;

    // 3b. Stale unfilled opening entry limit cleanup: cancel passive agent-owned opening BUY /
    //     SELL_SHORT limits that remained 100% unfilled for >= max(interval_seconds * 2, 1200)s
    //     during active market session so resting entries never starve buying power.
    //     NEVER touches protective exit/stop/TP/bracket legs, closing orders, or foreign orders.
    let (stale_entries_cancelled, confirmed_stale_canceled_ids) =
        cleanup_stale_opening_entry_orders(
            broker,
            &risk_policy,
            &mut pre_snapshot,
            &mut open_orders,
            &mut runtime_state,
            &agent_prefix,
            managed_set.as_ref(),
            active_session,
            config.interval_seconds,
            pre_now_utc,
            opts.dry_run,
        )
        .await;
    if (stale_entries_cancelled > 0 || !confirmed_stale_canceled_ids.is_empty()) && state_writable {
        persist_runtime_state(
            &state_store,
            &runtime_state,
            &confirmed_stale_canceled_ids,
            state_writable,
        );
    }

    // Prompt-only preview of rolling usage; the enforcing Stage B pipeline fails closed on faults.
    let ledger_entries_pre = velocity_ledger.load_entries().unwrap_or_else(|err| {
        tracing::warn!(error = %err, "velocity ledger unreadable for prompt summary preview");
        Vec::new()
    });
    let (pending_sym_pre, pending_tot_pre) = approval_queue
        .pending_notional_totals(&config.agent_id, config.execution_env, pre_now_utc)
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, "approval queue unreadable for prompt summary preview");
            (BTreeMap::new(), FixedDecimal::ZERO)
        });
    let pre_rolling_24h = compute_sliding_window_totals(
        &ledger_entries_pre,
        &open_orders,
        &pending_sym_pre,
        pending_tot_pre,
        &config.agent_id,
        config.execution_env,
        "",
        86_400,
        pre_now_utc,
    );
    let permission_summary = build_permission_prompt_summary(
        config.permission_policy.as_ref(),
        config.execution_env,
        pre_snapshot.equity_nav,
        &pre_rolling_24h,
        turbo_revoked,
        pre_now_utc,
    );

    // Update simulator mark prices if quotes / ground truth arrived
    let mut prefetched_asset_specs: BTreeMap<String, AssetSpec> = BTreeMap::new();
    let mut overnight_tradable_by_symbol: BTreeMap<String, bool> = BTreeMap::new();
    if !skip_non_tradeable_llm {
        let prefetch_syms: Vec<&str> = symbols.iter().take(25).map(String::as_str).collect();
        for chunk in prefetch_syms.chunks(4) {
            let f0 = async {
                match chunk.first() {
                    Some(&s) => Some((s, broker.get_asset_spec(s).await)),
                    None => None,
                }
            };
            let f1 = async {
                match chunk.get(1) {
                    Some(&s) => Some((s, broker.get_asset_spec(s).await)),
                    None => None,
                }
            };
            let f2 = async {
                match chunk.get(2) {
                    Some(&s) => Some((s, broker.get_asset_spec(s).await)),
                    None => None,
                }
            };
            let f3 = async {
                match chunk.get(3) {
                    Some(&s) => Some((s, broker.get_asset_spec(s).await)),
                    None => None,
                }
            };
            let (r0, r1, r2, r3) = tokio::join!(f0, f1, f2, f3);
            for item in [r0, r1, r2, r3].into_iter().flatten() {
                let (sym, res) = item;
                if let Ok(spec) = res {
                    let canon = canonicalize_symbol(sym);
                    overnight_tradable_by_symbol.insert(canon.clone(), spec.overnight_tradable);
                    prefetched_asset_specs.insert(canon, spec);
                }
            }
        }
    }
    let market_session_ctx = MarketSessionContext {
        session_phase: active_session.as_phase_str().to_string(),
        session: active_session,
        can_trade_equities: active_session.can_trade_equities(),
        can_trade_options: active_session.can_trade_options(),
        is_extended_hours: active_session.is_extended_hours(),
        schedule_mode: effective_clock_mode.as_str().to_string(),
        overnight_tradable_by_symbol,
    };

    // 3c. Cycle-start exit reconciliation:
    //     - Auto-re-arms ONLY holdings with a recovered explicit AI PendingExitPlan.
    //     - Surfaces any holding lacking both a resting exit AND a recovered plan in
    //       `CycleContext::unprotected_holdings` so the AI trader decides how to manage it!
    let managed_hash_set: Option<HashSet<String>> = managed_set
        .as_ref()
        .map(|s| s.iter().cloned().collect());
    let reconcile_exits = ExitOrderManager::reconcile_unprotected_positions_scoped(
        broker,
        &state_store,
        &risk_policy,
        &pre_snapshot,
        &open_orders,
        Some(&market_session_ctx),
        opts.dry_run,
        managed_hash_set.as_ref(),
    )
    .await;
    if reconcile_exits.immediate_fill {
        pre_snapshot = broker.get_account_snapshot().await?;
        runtime_state.funding_ledger.apply_to_pre_snapshot(
            &mut pre_snapshot, runtime_state.cumulative_realized_pnl(),
        );
        open_orders = broker.list_open_orders().await?;
        runtime_state.merge_external_pending_orders(&state_store.load().map_err(EngineError::Io)?, &BTreeSet::new());
    } else if !reconcile_exits.auto_armed_refs.is_empty()
        || (!opts.dry_run && !reconcile_exits.unprotected_holdings.is_empty() && !open_orders.is_empty())
    {
        if let Ok(refreshed_open) = broker.list_open_orders().await {
            open_orders = refreshed_open;
        }
        if let Ok(disk_st) = state_store.load() {
            runtime_state.merge_external_pending_orders(&disk_st, &BTreeSet::new());
        }
    }
    let unprotected_holdings: Vec<UnprotectedHolding> = match managed_set.as_ref() {
        Some(allowed) => reconcile_exits
            .unprotected_holdings
            .into_iter()
            .filter(|h| {
                let sym = canonicalize_symbol(&h.symbol);
                let root = crate::risk::symbol_underlying_root(&sym);
                allowed.contains(&sym) || allowed.contains(&root)
            })
            .collect(),
        None => reconcile_exits.unprotected_holdings,
    };

    // 3d. Reconstruct IRS 30-day wash-sale cooldown windows directly from broker fill history +
    //     local realized-loss ledger (+ gateway `/v1/wash-sales` when running through trade-gateway)
    //     so cooldowns survive container restarts, DB wipes, and corrupt-state quarantine.
    let now_ws = Utc::now();
    let (ws_fills, wash_sale_history_unavailable) =
        match broker.list_fills_for_wash_sale().await {
            Ok(fills) => (fills, false),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "broker fill fetch for advisory wash-sale guideline failed; proceeding without wash-sale cooldown context"
                );
                (Vec::new(), true)
            }
        };
    let extracted_ws_losses = crate::wash_sale::extract_realized_loss_records_from_fills(&ws_fills);
    runtime_state.record_wash_sale_losses(&extracted_ws_losses, now_ws);
    let wash_sale_cooldowns = if risk_policy.wash_sale_policy.surfaces_to_ai() {
        let mut cds = crate::wash_sale::reconstruct_wash_sale_cooldowns(
            &ws_fills,
            &runtime_state.wash_sale_losses,
            now_ws,
        );
        if let Some(gw_cooldowns) = broker.fetch_gateway_wash_sale_cooldowns().await {
            for c in gw_cooldowns {
                if !cds
                    .iter()
                    .any(|ex| ex.symbol == c.symbol && ex.underlying == c.underlying)
                {
                    cds.push(c);
                }
            }
            cds.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        }
        cds
    } else {
        Vec::new()
    };

    let same_session_closed = risk_policy
        .same_session_reentry_cooldown_mins
        .filter(|&mins| mins > 0)
        .map(|mins| crate::risk::reconstruct_same_session_closed_symbols(&ws_fills, now_ws, mins))
        .unwrap_or_default();

    let review_time = Utc::now();
    news_review.retain(|item| item.fresh(review_time));
    let price_review = crate::price_review::Request::new(
        config, &watched_symbols, prices, client.allows_platform_reads(), review_time,
    );
    let mut temp_ctx = CycleContext {
        price_review,
        news_review,
        run_id: run_id.clone(),
        agent_id: config.agent_id.clone(),
        template: template.clone(),
        account: pre_snapshot.clone(),
        open_orders: open_orders.clone(),
        quotes,
        ground_truth,
        desk_cards,
        symbols: symbols.clone(),
        benchmark_symbol: config.benchmark_symbol.clone(),
        risk_policy: risk_policy.clone(),
        market_session: Some(market_session_ctx),
        permission_summary: Some(permission_summary),
        permission_feedback: Vec::new(),
        unprotected_holdings: unprotected_holdings.clone(),
        wash_sale_cooldowns: wash_sale_cooldowns.clone(),
        same_session_closed: same_session_closed.clone(),
        watched_symbols: watched_symbols.clone(),
        strategy_pool_items: strategy_pool_items.clone(),
        option_chains,
        market_cycle,
        effective_regime_guidance,
    };
    let pre_spot_prices = temp_ctx.spot_prices_map();
    if !pre_spot_prices.is_empty() {
        broker.update_mark_prices(&pre_spot_prices).await;
        pre_snapshot = broker.get_account_snapshot().await?;
        runtime_state
            .funding_ledger
            .apply_to_pre_snapshot(&mut pre_snapshot, runtime_state.cumulative_realized_pnl());
        temp_ctx.account = pre_snapshot.clone();
    }

    // 4. Invoke configured decision adapter (Turn 0) — skip when session cannot trade
    //    (closed/break or extended-hours with `allow_extended_hours=false`) and off-hours paper
    //    orders are disabled, while completing telemetry & fill sync cleanly.
    let price_baseline = review_quotes.and_then(|samples|
        crate::price_review::Baseline::capture(config, &temp_ctx, Utc::now(), samples));
    let mut decision = if maintenance {
        tracing::info!(run_id = %run_id, "provider cooldown, completing broker maintenance without a model call");
        closed_session_stand_pat_decision(active_session)
    } else if skip_non_tradeable_llm {
        tracing::info!(
            run_id = %run_id,
            session = %active_session,
            allow_extended_hours = risk_policy.allow_extended_hours,
            "skipping LLM adapter.decide outside tradeable market session"
        );
        closed_session_stand_pat_decision(active_session)
    } else {
        adapter.decide(&decision_input(&temp_ctx, &runtime_state, &agent_prefix)).await?
    };
    let mut tool_calls_count = decision.tool_calls_count;
    let mut web_searches_count = decision.web_searches_count;
    let mut tool_names = decision.tool_names.clone();
    let mut trajectory = decision.trajectory.clone();
    let mut orders_proposed = decision.orders.len();
    let orig_orders_snapshot = decision.orders.clone();
    // Snapshot original conviction per symbol for the `#333` anti-conviction-gaming clamp (keep first).
    let mut orig_convictions: BTreeMap<String, i32> = BTreeMap::new();
    for inv in &decision.run_analysis.reviewed_investments {
        let s = canonicalize_symbol(&inv.symbol);
        if !s.is_empty() {
            orig_convictions.entry(s).or_insert(inv.conviction);
        }
    }

    let kill_switch_active = is_kill_switch_active(config);
    let live_4lock_confirmed = opts.allow_live
        && (config.confirm_live_trading || env_is_truthy("QUANTVIBE_CONFIRM_LIVE_TRADING"));
    let active_symbol_cooldowns = runtime_state.active_symbol_cooldowns(
        effective_now_override.unwrap_or_else(Utc::now),
    );
    let mut pipeline_rt = PipelineRuntime {
        kill_switch_active,
        turbo_revoked,
        live_4lock_confirmed,
        velocity_enforced,
        consecutive_losses: streak_losses,
        prior_grounding_failures: streak_grounding,
        quotes_sub_blocked,
        gt_sub_blocked: ground_truth_sub_blocked,
        dc_sub_blocked: desk_card_sub_blocked,
        platform_enabled,
        platform_unreachable,
        ground_truth_unavailable,
        broker_supports_bracket_orders: broker_caps.supports_bracket_orders,
        wash_sale_history_unavailable,
        funding_ledger: runtime_state.funding_ledger.clone(),
        cumulative_realized_pnl: runtime_state.cumulative_realized_pnl(),
        pending_exit_plans: runtime_state.pending_exit_plans.clone(),
        now_override: effective_now_override,
        symbol_cooldowns: active_symbol_cooldowns.clone(),
        snapshots,
    };

    let mut eval = evaluate_decision_pipeline(
        config,
        client,
        broker,
        &risk_policy,
        &market_clock,
        &approval_queue,
        &velocity_ledger,
        &agent_prefix,
        &run_id,
        0,
        &mut temp_ctx,
        &mut decision,
        open_orders,
        pre_snapshot,
        managed_set.as_ref(),
        &mut pipeline_rt,
        &prefetched_asset_specs,
        None,
    )
    .await?;

    if !opts.dry_run
        && !pipeline_rt.turbo_revoked
        && eval.permission_verdicts.iter().any(|v| v.turbo_demoted)
    {
        persist_turbo_demotion_sentinel(config, eval.now_utc);
        pipeline_rt.turbo_revoked = true;
    }

    // 7b. Bounded 1-Retry Permission Adaptation (`#333`):
    //     ONLY if policy enables adaptation (`max_permission_adapt_retries >= 1`) AND at least one
    //     blocked/escalated order has `can_adapt == true` (sizing or order-type adjustment inside
    //     human bounds; NEVER triggered for non-adaptable DENY/blacklist/kill-switch/exhausted cap).
    let mut permission_adaptation_attempts: Vec<PermissionAdaptationAttempt> = Vec::new();
    let max_adapt_retries = config
        .permission_policy
        .as_ref()
        .map(|p| p.max_permission_adapt_retries.min(1))
        .unwrap_or(0);
    let adaptable_feedback: Vec<PermissionFeedback> = eval
        .permission_feedback
        .iter()
        .filter(|f| f.can_adapt)
        .cloned()
        .collect();

    if max_adapt_retries >= 1 && !adaptable_feedback.is_empty() {
        let mut retry_ctx = temp_ctx.clone();
        retry_ctx.account = eval.pre_snapshot.clone();
        retry_ctx.open_orders = eval.open_orders.clone();
        retry_ctx.permission_feedback = adaptable_feedback.clone();

        let mut retry_decision = adapter.decide(&decision_input(&retry_ctx, &runtime_state, &agent_prefix)).await?;
        tool_calls_count = tool_calls_count.saturating_add(retry_decision.tool_calls_count);
        web_searches_count = web_searches_count.saturating_add(retry_decision.web_searches_count);
        for name in &retry_decision.tool_names {
            if !tool_names.contains(name) {
                tool_names.push(name.clone());
            }
        }
        let seq_offset = trajectory.iter().map(|ev| ev.seq).max().unwrap_or(0);
        for ev in &retry_decision.trajectory {
            let mut shifted = ev.clone();
            shifted.seq = seq_offset.saturating_add(ev.seq.max(1));
            trajectory.push(shifted);
        }
        let adapted_orders_snapshot = retry_decision.orders.clone();
        orders_proposed = retry_decision.orders.len();

        // Anti-Conviction-Gaming Lock (`#333`): clamp every revised conviction to
        // `min(original_conviction, revised_conviction)`, and bound any symbol first introduced
        // on the retry turn to conviction 0, so the AI can neither inflate conviction nor swap to
        // an unclamped ticker to bypass an `AGENT_DECIDES` threshold.
        clamp_retry_convictions(&mut retry_decision, &orig_convictions);

        permission_adaptation_attempts.push(PermissionAdaptationAttempt {
            initial_orders: orig_orders_snapshot,
            feedback: adaptable_feedback,
            adapted_orders: adapted_orders_snapshot,
        });

        let retry_eval = evaluate_decision_pipeline(
            config,
            client,
            broker,
            &risk_policy,
            &eval.market_clock,
            &approval_queue,
            &velocity_ledger,
            &agent_prefix,
            &run_id,
            1,
            &mut temp_ctx,
            &mut retry_decision,
            eval.open_orders,
            eval.pre_snapshot,
            managed_set.as_ref(),
            &mut pipeline_rt,
            &prefetched_asset_specs,
            Some(&orig_convictions),
        )
        .await?;

        decision = retry_decision;
        eval = retry_eval;
        if !opts.dry_run
            && !pipeline_rt.turbo_revoked
            && eval.permission_verdicts.iter().any(|v| v.turbo_demoted)
        {
            persist_turbo_demotion_sentinel(config, eval.now_utc);
            pipeline_rt.turbo_revoked = true;
        }
    }

    if eval.dexter_gated {
        runtime_state.record_grounding_outcome(eval.dexter_report.passed);
    }

    let now_utc = eval.now_utc;
    let market_clock = eval.market_clock;
    let open_orders = eval.open_orders;
    let mut pre_snapshot = eval.pre_snapshot;
    let spot_prices = eval.spot_prices;
    let live_quotes = eval.live_quotes;
    let asset_specs = eval.asset_specs;
    let daily_stats = eval.daily_stats;
    let mut dexter_report = eval.dexter_report;
    let packs_vec = eval.packs_vec;
    let approved_orders = eval.approved_orders;
    let mut rejected_orders = eval.rejected_orders;
    let permission_feedback = eval.permission_feedback;
    let permission_verdicts = eval.permission_verdicts;
    let risk_effect_by_coid = eval.risk_effect_by_coid;
    let turbo_granted_coids = eval.turbo_granted_coids;

    // Enqueue final Stage B HUMAN_REVIEW items into local ApprovalQueue (or dry-run preview)
    let mut orders_pending_approval: Vec<PendingApprovalRecord> = Vec::new();
    for mut item in eval.pending_review_items {
        if item.order.rationale.trim().is_empty() {
            item.order.rationale = resolve_order_rationale(&item.order, &decision.run_analysis);
        }
        let ttl_secs = config
            .permission_policy
            .as_ref()
            .map(|p| match item.order.asset_type {
                crate::risk::AssetType::Option => p.governance.approval_ttl_seconds_option,
                _ => p.governance.approval_ttl_seconds_equity,
            })
            .filter(|&t| t > 0)
            .unwrap_or(config.approval_ttl_seconds);
        let mandate = crate::mandate::Mandate::from_slug(&template.slug);
        if opts.dry_run {
            let sha = crate::approvals::scoped_intent_sha256(
                &config.agent_id,
                config.execution_env,
                &item.order,
                mandate,
            );
            orders_pending_approval.push(PendingApprovalRecord {
                intent_id: format!("dryrun-appr-{}", &Uuid::new_v4().simple().to_string()[..8]),
                intent_sha256: sha,
                mandate,
                agent_id: config.agent_id.clone(),
                execution_env: config.execution_env,
                order: item.order,
                observed_spot_price: item.observed_spot,
                notional_usd: item.exposure_notional,
                matched_rule_ids: item.verdict.matched_rule_ids,
                explanation: item.verdict.explanation,
                created_at_utc: now_utc.to_rfc3339(),
                expires_at_utc: (now_utc + chrono::Duration::seconds(ttl_secs as i64)).to_rfc3339(),
                status: crate::approvals::PendingApprovalStatus::Pending,
                broker_order_ref: None,
                resolved_at_utc: None,
                resolution_note: Some("dry-run preview (not persisted)".into()),
                sector: item.sector,
                industry: item.industry,
            });
        } else {
            let rec = approval_queue.enqueue_with_metadata(
                &config.agent_id,
                config.execution_env,
                item.order,
                item.observed_spot,
                item.exposure_notional,
                item.verdict.matched_rule_ids,
                item.verdict.explanation,
                ttl_secs,
                now_utc,
                ApprovalMetadata {
                    mandate,
                    sector: item.sector,
                    industry: item.industry,
                },
            )?;
            if let Some(ref webhook) = config.approval_webhook_url {
                if let Err(err) = notify_pending_approval_webhook(webhook, &rec).await {
                    tracing::warn!(
                        intent_id = %rec.intent_id,
                        error = %err,
                        "approval webhook notification failed (intent remains queued locally)"
                    );
                }
            }
            tracing::info!(
                intent_id = %rec.intent_id,
                symbol = %rec.order.symbol,
                notional_usd = %rec.notional_usd,
                sha256 = %rec.intent_sha256,
                "Stage B permission policy queued order for human approval"
            );
            orders_pending_approval.push(rec);
        }
    }

    let option_contracts_post = temp_ctx.hydrated_option_contracts_map();
    let risk_ctx = RiskEvalContext {
        now_utc,
        open_orders: &open_orders,
        agent_order_prefix: Some(&agent_prefix),
        market_clock: Some(&market_clock),
        asset_specs: &asset_specs,
        live_quotes: &live_quotes,
        daily_stats: daily_stats.as_ref(),
        kill_switch_active,
        kill_switch_allow_risk_reducing: config.kill_switch_allow_risk_reducing,
        is_live: broker.is_live(),
        managed_symbols_allowlist: managed_set.as_ref(),
        schedule_mode: effective_clock_mode,
        broker_supports_bracket_orders: broker_caps.supports_bracket_orders,
        wash_sale_cooldowns: &wash_sale_cooldowns,
        wash_sale_history_unavailable,
        same_session_closed: &same_session_closed,
        require_live_option_quotes: true,
        market_cycle: temp_ctx.market_cycle.as_ref(),
        option_contracts: &option_contracts_post,
        quotes: Some(&temp_ctx.quotes),
        ground_truth: Some(&temp_ctx.ground_truth),
        desk_cards: Some(&temp_ctx.desk_cards),
        ground_truth_unavailable,
        symbol_cooldowns: &active_symbol_cooldowns,
        ..Default::default()
    };

    if !opts.dry_run {
        for rej in &rejected_orders {
            runtime_state.record_symbol_rejection_cooldown(
                &rej.order.symbol,
                &rej.code,
                now_utc,
            );
        }
    }

    // 8. Local DLP pre-flight scan BEFORE any telemetry push or broker commit
    if telemetry_enabled {
        let dlp_analysis = scan_json(&decision.run_analysis, DlpScanMode::TelemetryPayload)?;
        if !dlp_analysis.passed {
            return Err(EngineError::DlpBlocked(dlp_analysis));
        }
        let dlp_orders = scan_json(&approved_orders, DlpScanMode::TelemetryPayload)?;
        if !dlp_orders.passed {
            return Err(EngineError::DlpBlocked(dlp_orders));
        }
        let dlp_metrics = scan_json(
            &(&decision.cited_metrics, &decision.ground_truth_snapshot_id),
            DlpScanMode::TelemetryPayload,
        )?;
        if !dlp_metrics.passed {
            return Err(EngineError::DlpBlocked(dlp_metrics));
        }
    }

    // Collect tracked exit & entry order IDs from PendingExitPlans so agent-managed exits
    // (agent `exit_ag_*` orders and tracked bracket/OCO child legs) participate cleanly in
    // cancel-before-close without being misclassified as foreign manual orders.
    let (tracked_exit_order_ids, tracked_entry_order_ids) = order_context::tracked(&runtime_state);

    // 9. P0-1 & P0-2: Agent-scoped Open-Order Reconciliation (NEVER cancels foreign/manual orders;
    //    verifies terminal status + final_filled_qty on EVERY cancelled order; fails closed on poll error!)
    let approved_orders = if !opts.dry_run && !approved_orders.is_empty() && !open_orders.is_empty() {
        observed_orders.before_reconcile(
            &state_store, &velocity_ledger, broker, &open_orders, &risk_effect_by_coid,
            approved_orders, &mut rejected_orders,
        ).await.map_err(EngineError::Io)?
    } else {
        approved_orders
    };
    let reconciliation = reconcile_open_orders(
        broker,
        &risk_policy,
        &mut pre_snapshot,
        &runtime_state.funding_ledger,
        runtime_state.cumulative_realized_pnl(),
        &spot_prices,
        &open_orders,
        &agent_prefix,
        &tracked_exit_order_ids,
        &tracked_entry_order_ids,
        approved_orders,
        &mut rejected_orders,
        &risk_ctx,
        crate::mandate::Mandate::from_slug(&temp_ctx.template.slug),
        opts.dry_run,
        effective_now_override,
    )
    .await?;
    let approved_orders = reconciliation.orders_to_submit;
    let orders_cancelled = stale_entries_cancelled + reconciliation.orders_cancelled;
    let orders_skipped_duplicate = reconciliation.orders_skipped_duplicate;
    let open_orders = reconciliation.refreshed_open_orders.unwrap_or(open_orders);

    // 9b. Execute deterministic AI resting-exit `order_adjustments` (modify target/stop via
    //     `replace_order` with verified cancel+replace fallback, OR attach resting exit to an
    //     `UNPROTECTED_HOLDING` when `order_id == None`). Skip symbols that already have a
    //     closing order (SELL, or BUY covering a short position) approved in `approved_orders`.
    let closing_symbols_in_batch: BTreeSet<String> = approved_orders
        .iter()
        .filter(|o| match o.side {
            OrderSide::Sell => true,
            OrderSide::Buy => pre_snapshot
                .positions
                .iter()
                .any(|p| symbols_equal(&p.symbol, &o.symbol) && p.quantity.is_negative()),
        })
        .map(|o| canonicalize_symbol(&o.symbol))
        .filter(|s| !s.is_empty())
        .collect();
    let orders_adjusted = if !opts.dry_run
        && dexter_report.passed
        && !decision.order_adjustments.is_empty()
    {
        execute_order_adjustments_with_policy(
            config,
            broker,
            &broker_caps,
            risk_policy.allow_extended_hours,
            risk_policy.min_reward_risk_ratio,
            &pre_snapshot,
            &open_orders,
            managed_set.as_ref(),
            &closing_symbols_in_batch,
            temp_ctx.market_session.as_ref(),
            &run_id,
            &decision.order_adjustments,
            &mut runtime_state,
        )
        .await
    } else {
        0
    };

    // 10. Per-order pre-trade SHA-256 intent commit (`#326` #1) + local broker execution
    let mut intent_commit_ids: Vec<String> = Vec::new();
    let mut fill_commit_map: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut fills_executed = Vec::new();
    let mut orders_pending: usize = 0;
    let mut telemetry_errors: Vec<String> = Vec::new();
    let mut submit_attempts: usize = 0;
    let mut journal_failure = None;

    let mut completed_pending_refs: BTreeSet<String> = BTreeSet::new();
    let mut removed_exit_plan_keys: BTreeSet<String> = BTreeSet::new();
    if !opts.dry_run {
        for (idx, order) in approved_orders.iter().enumerate() {
            let risk_effect = risk_effect_by_coid
                .get(&order.client_order_id)
                .copied()
                .unwrap_or_else(|| {
                    // Never classified in Stage B (should not happen): classify conservatively.
                    ProFormaBook::new(&pre_snapshot.positions, &open_orders, Some(&agent_prefix))
                        .classify(order)
                        .1
                });

            let wa_coid = order.client_order_id.trim().to_string();
            if wa_coid.is_empty() || !runtime_state.can_journal_order()
                || runtime_state.pending_orders.contains_key(&wa_coid)
                || submission_recovery::check_outstanding(
                    &runtime_state, broker, &open_orders, order,
                    risk_effect == PermissionRiskEffect::RiskReducing,
                ).await.is_err()
            {
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "UNRESOLVED_SUBMISSION".into(),
                    reason: "full journal, conflicting client ID or prior submission awaiting broker confirmation".into(),
                });
                continue;
            }
            // P1-2: check kill switch & Turbo revocation before writing ledger or committing intent.
            if is_kill_switch_active(config)
                && !(config.kill_switch_allow_risk_reducing
                    && risk_effect == PermissionRiskEffect::RiskReducing)
            {
                tracing::warn!(symbol = %order.symbol, "kill switch engaged before submission; blocking order");
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "KILL_SWITCH_ACTIVE".to_string(),
                    reason: "kill switch engaged immediately before broker submission".to_string(),
                });
                continue;
            }
            if turbo_granted_coids.contains(&order.client_order_id) && is_turbo_revoked(config) {
                tracing::warn!(symbol = %order.symbol, "Turbo revoked before submission; blocking Turbo-granted order");
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "TURBO_REVOKED_BEFORE_SUBMIT".to_string(),
                    reason: "Turbo Mode was revoked after Stage B granted this order; not submitting".to_string(),
                });
                continue;
            }

            let spot = spot_prices.get(&order.symbol).copied();
            let order_notional = compute_order_exposure_notional(
                order,
                spot.or(order.limit_price).unwrap_or(FixedDecimal::ZERO),
            );

            // P0-2: persist the velocity intent BEFORE intent commit and broker submission.
            let must_persist_ledger = ledger_required_for_effect(
                config.permission_policy.as_ref(),
                config.execution_env,
                broker.is_live(),
                risk_effect,
            );
            let ledger_entry = VelocityEntry {
                timestamp_utc: Utc::now().to_rfc3339(),
                agent_id: config.agent_id.clone(),
                execution_env: config.execution_env,
                symbol: order.symbol.clone(),
                notional_usd: order_notional,
                risk_effect,
                client_order_id: order.client_order_id.clone(),
            };
            let ledger_persisted = match velocity_ledger.reserve_entry(ledger_entry, Utc::now()) {
                Ok(true) => true,
                Ok(false) => {
                    rejected_orders.push(RejectedOrder {
                        order: order.clone(), code: "UNRESOLVED_SUBMISSION".into(),
                        reason: "client ID already reserved".into(),
                    });
                    continue;
                }
                Err(err) if must_persist_ledger => {
                    tracing::error!(
                        symbol = %order.symbol,
                        path = %velocity_ledger.path().display(),
                        error = %err,
                        "velocity ledger persist failed; aborting submission fail-closed"
                    );
                    rejected_orders.push(RejectedOrder {
                        order: order.clone(),
                        code: "VELOCITY_LEDGER_IO_ERROR".to_string(),
                        reason: format!(
                            "failed to persist velocity ledger {} before submission: {err}",
                            velocity_ledger.path().display()
                        ),
                    });
                    continue;
                }
                Err(err) => {
                    tracing::warn!(
                        symbol = %order.symbol,
                        error = %err,
                        "velocity ledger persist failed (not enforced for this order); continuing"
                    );
                    false
                }
            };

            let mut order_commit_pair: Option<(String, String)> = None;
            if telemetry_enabled && config.commit_intents {
                let reveal_nonce = Uuid::new_v4().to_string();
                let commit_sha256 = compute_intent_commit_sha256(
                    &config.agent_id,
                    &order.symbol,
                    order.side.as_wire_str(),
                    &reveal_nonce,
                );
                let commit_req = TelemetryIntentCommitRequest {
                    agent_id: config.agent_id.clone(),
                    idempotency_key: format!("commit-{run_id}-{idx}"),
                    commit_sha256,
                    client_committed_at_utc: Utc::now().to_rfc3339(),
                };
                // The client honors `Retry-After` on 429/503. On final failure we degrade
                // cleanly: the order is still submitted (its fill is simply unverified) and
                // every already-submitted order keeps its tracking.
                match client.commit_intent(&config.agent_id, &commit_req).await {
                    Ok(commit_resp) if !commit_resp.intent_commit_id.is_empty() => {
                        intent_commit_ids.push(commit_resp.intent_commit_id.clone());
                        order_commit_pair = Some((commit_resp.intent_commit_id, reveal_nonce));
                    }
                    Ok(_) => {
                        telemetry_errors.push(format!(
                            "intent commit for {} returned an empty intent_commit_id",
                            order.symbol
                        ));
                    }
                    Err(err) => {
                        let msg = redact_secrets(&err.to_string(), &[]);
                        tracing::warn!(
                            symbol = %order.symbol,
                            error = %msg,
                            "pre-trade intent commit failed; submitting without commit (fill will be unverified)"
                        );
                        telemetry_errors.push(format!("intent commit failed for {}: {msg}", order.symbol));
                    }
                }
            }

            // P1-2: re-check IMMEDIATELY before broker.submit_order() (in case toggled during commit).
            if is_kill_switch_active(config)
                && !(config.kill_switch_allow_risk_reducing
                    && risk_effect == PermissionRiskEffect::RiskReducing)
            {
                if ledger_persisted {
                    let _ = velocity_ledger.remove_entry(&order.client_order_id);
                }
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "KILL_SWITCH_ACTIVE".to_string(),
                    reason: "kill switch engaged immediately before broker submission".to_string(),
                });
                continue;
            }
            if turbo_granted_coids.contains(&order.client_order_id) && is_turbo_revoked(config) {
                if ledger_persisted {
                    let _ = velocity_ledger.remove_entry(&order.client_order_id);
                }
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "TURBO_REVOKED_BEFORE_SUBMIT".to_string(),
                    reason: "Turbo Mode was revoked after Stage B granted this order; not submitting".to_string(),
                });
                continue;
            }

            let close_avg_cost = if risk_effect == PermissionRiskEffect::RiskReducing {
                pre_snapshot
                    .positions
                    .iter()
                    .find(|p| symbols_equal(&p.symbol, &order.symbol))
                    .map(|p| p.avg_cost)
                    .filter(|c| c.is_positive())
            } else {
                None
            };

            if let Err(reason) = crate::cedar_guard::authorize_broker_order(
                config,
                order,
                spot,
                is_kill_switch_active(config),
                risk_effect == PermissionRiskEffect::RiskReducing,
                true,
            ) {
                if ledger_persisted {
                    let _ = velocity_ledger.remove_entry(&order.client_order_id);
                }
                rejected_orders.push(RejectedOrder {
                    order: order.clone(),
                    code: "OMNI_POLICY_CEDAR_DENIED".to_string(),
                    reason,
                });
                continue;
            }

            let effective_rationale = resolve_order_rationale(order, &decision.run_analysis);
            let is_opening_entry = risk_effect != PermissionRiskEffect::RiskReducing;
            let has_explicit_exit_plan =
                order.take_profit_price.is_some() || order.stop_loss_price.is_some();
            let wrote_ahead_order = state_writable;
            let wrote_ahead_plan = wrote_ahead_order && is_opening_entry && has_explicit_exit_plan;
            if wrote_ahead_order {
                let (wa_commit_id, wa_nonce) = order_commit_pair.clone().unwrap_or_default();
                let wa_now = Utc::now().to_rfc3339();
                runtime_state.record_pending_order(
                    &wa_coid,
                    PendingOrderRecord {
                        client_order_id: order.client_order_id.clone(),
                        symbol: order.symbol.clone(),
                        side: order.side,
                        intent_commit_id: wa_commit_id,
                        intent_reveal_nonce: wa_nonce,
                        close_avg_cost,
                        created_at_utc: wa_now.clone(),
                        streak_applied: false,
                        rationale: effective_rationale.clone(),
                        run_id: run_id.clone(),
                        completed: false,
                    },
                );
                if wrote_ahead_plan {
                    let bracket_native = order.order_class == Some(OrderClass::Bracket);
                    runtime_state.record_pending_exit_plan(PendingExitPlan {
                        entry_order_id: String::new(),
                        client_order_id: order.client_order_id.clone(),
                        symbol: canonicalize_symbol(&order.symbol),
                        asset_type: order.asset_type,
                        side: order.side,
                        qty: order.quantity,
                        entry_price: order.limit_price.or(spot),
                        take_profit_price: order.take_profit_price,
                        stop_loss_price: order.stop_loss_price,
                        stop_loss_limit_price: order.stop_loss_limit_price,
                        bracket_attached_natively: bracket_native,
                        exit_order_ids: Vec::new(),
                        status: PendingExitPlanStatus::AwaitingEntryFill,
                        created_at_utc: wa_now.clone(),
                        updated_at_utc: wa_now,
                    });
                }
            }
            let submission = match submission_recovery::journal_then_submit(
                &state_store, &mut runtime_state, &observed_orders, !is_opening_entry,
                &completed_pending_refs, &removed_exit_plan_keys,
                &wa_coid, ledger_persisted.then_some(&velocity_ledger),
                broker.submit_order(order, spot),
            ).await {
                Ok(result) => result,
                Err(error) if matches!(error.kind(),
                    std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::WouldBlock) => {
                    rejected_orders.push(RejectedOrder {
                        order: order.clone(), code: "UNRESOLVED_SUBMISSION".into(),
                        reason: error.to_string(),
                    });
                    continue;
                }
                Err(error) => {
                    rejected_orders.push(RejectedOrder {
                        order: order.clone(), code: "JOURNAL_WRITE_FAILED".into(),
                        reason: "unable to persist order, stopping submissions".into(),
                    });
                    journal_failure = Some(error);
                    break;
                }
            };

            submit_attempts += 1;
            match submission {
                Ok(OrderSubmission::Filled(mut fill)) => {
                    if wrote_ahead_order {
                        runtime_state.pending_orders.remove(&wa_coid);
                        completed_pending_refs.insert(wa_coid.clone());
                    }
                    if is_generic_or_empty_fill_rationale(&fill.rationale)
                        && !effective_rationale.is_empty()
                    {
                        fill.rationale = effective_rationale;
                    }
                    if fill.realized_pnl.is_zero() {
                        if let Some(avg_cost) = close_avg_cost {
                            fill.realized_pnl = compute_close_realized_pnl(&fill, avg_cost);
                        }
                    }
                    if let Some(pair) = order_commit_pair {
                        fill_commit_map.insert(fill.client_fill_id.clone(), pair);
                    }
                    if !runtime_state.is_fill_locally_recorded(&fill.client_fill_id) {
                        runtime_state.add_realized_pnl(fill.realized_pnl);
                        runtime_state
                            .apply_fill_outcome(classify_fill_outcome(&fill, close_avg_cost));
                        runtime_state
                            .mark_locally_recorded(std::slice::from_ref(&fill.client_fill_id));
                        observed_orders.observe_own_fill(&runtime_state);
                    }
                    if fill.side == OrderSide::Sell && fill.realized_pnl.is_negative() {
                        let loss_recs = crate::wash_sale::extract_realized_loss_records_from_fills(
                            std::slice::from_ref(fill.as_ref()),
                        );
                        runtime_state.record_wash_sale_losses(&loss_recs, Utc::now());
                    }

                    // Persist PendingExitPlan for opening entries (long BUY & short SELL) & trigger
                    // idempotent exit arming on instant fill (no-op if broker bracket already armed it!).
                    if is_opening_entry && has_explicit_exit_plan {
                        if wrote_ahead_plan {
                            if let Ok(disk_st) = state_store.load() {
                                runtime_state.merge_external_pending_orders(
                                    &disk_st,
                                    &completed_pending_refs,
                                );
                            }
                        }
                        let existing_wa = if wrote_ahead_plan && fill.broker_order_ref.trim() != wa_coid {
                            removed_exit_plan_keys.insert(wa_coid.clone());
                            runtime_state.pending_exit_plans.remove(&wa_coid)
                        } else {
                            None
                        };
                        let now_iso = Utc::now().to_rfc3339();
                        let bracket_native = order.order_class == Some(OrderClass::Bracket);
                        let mut plan = PendingExitPlan {
                            entry_order_id: fill.broker_order_ref.clone(),
                            client_order_id: order.client_order_id.clone(),
                            symbol: canonicalize_symbol(&order.symbol),
                            asset_type: order.asset_type,
                            side: order.side,
                            qty: fill.quantity,
                            entry_price: Some(fill.fill_price),
                            take_profit_price: order.take_profit_price,
                            stop_loss_price: order.stop_loss_price,
                            stop_loss_limit_price: order.stop_loss_limit_price,
                            bracket_attached_natively: bracket_native,
                            exit_order_ids: Vec::new(),
                            status: if bracket_native {
                                PendingExitPlanStatus::ProtectedByNativeBracket
                            } else {
                                PendingExitPlanStatus::AwaitingEntryFill
                            },
                            created_at_utc: now_iso.clone(),
                            updated_at_utc: now_iso,
                        };
                        if let Some(prev) = existing_wa {
                            for eid in prev.exit_order_ids {
                                if !eid.trim().is_empty() && !plan.exit_order_ids.contains(&eid) {
                                    plan.exit_order_ids.push(eid);
                                }
                            }
                            if prev.status != PendingExitPlanStatus::AwaitingEntryFill {
                                plan.status = prev.status;
                            }
                        }
                        runtime_state.record_pending_exit_plan(plan);
                        if !bracket_native && risk_policy.auto_place_exit_orders {
                            persist_runtime_state_with_removals(
                                &state_store,
                                &runtime_state,
                                &completed_pending_refs,
                                &removed_exit_plan_keys,
                                state_writable,
                            );
                            let instant_ev = OrderFillCallbackEvent {
                                fill_id: fill.client_fill_id.clone(),
                                order_id: fill.broker_order_ref.clone(),
                                client_order_id: order.client_order_id.clone(),
                                parent_order_id: None,
                                plugin_id: broker.name().to_string(),
                                symbol: canonicalize_symbol(&fill.symbol),
                                asset_type: match fill.asset_type {
                                    AssetType::Option => "option".to_string(),
                                    _ => "equity".to_string(),
                                },
                                side: match fill.side {
                                    OrderSide::Sell => "sell_to_open".to_string(),
                                    OrderSide::Buy => "buy".to_string(),
                                },
                                filled_qty: fill.quantity.to_string(),
                                filled_avg_price: fill.fill_price.to_string(),
                                order_status: "filled".to_string(),
                                order_class: order
                                    .order_class
                                    .unwrap_or_default()
                                    .as_wire_str()
                                    .to_string(),
                                has_active_child_legs: false,
                                armed_exit_order_ids: Vec::new(),
                                occurred_at_utc: fill.executed_at_utc.clone(),
                            };
                            if let Ok(outcome) = ExitOrderManager::on_entry_fill(
                                broker,
                                &state_store,
                                &risk_policy,
                                &instant_ev,
                            )
                            .await
                            {
                                tracing::info!(
                                    symbol = %fill.symbol,
                                    outcome = ?outcome,
                                    "post-instant-fill automatic exit reconciliation complete"
                                );
                                if let Ok(disk_st) = state_store.load() {
                                    runtime_state.merge_external_pending_orders(
                                        &disk_st,
                                        &completed_pending_refs,
                                    );
                                }
                            }
                        }
                    }
                    persist_runtime_state_with_removals(
                        &state_store,
                        &runtime_state,
                        &completed_pending_refs,
                        &removed_exit_plan_keys,
                        state_writable,
                    );

                    fills_executed.push(*fill);
                }
                Ok(OrderSubmission::Pending {
                    broker_order_ref,
                    status,
                    ..
                }) => {
                    orders_pending += 1;
                    // A queue ticket is not a broker order. Preserve the durable client-only record.
                    if status.eq_ignore_ascii_case("pending_approval")
                        || broker_order_ref.trim().is_empty() || broker_order_ref.trim() == wa_coid
                    {
                        if !broker_order_ref.trim().is_empty() && broker_order_ref.trim() != wa_coid {
                            runtime_state.pending_gateway_tickets.insert(wa_coid, broker_order_ref);
                            persist_runtime_state_with_removals(&state_store, &runtime_state,
                                &completed_pending_refs,&removed_exit_plan_keys,state_writable);
                        }
                        continue;
                    }
                    // P1-10: persist the commit/reveal pair + AI rationale so a delayed fill on a
                    // later cycle reveals the exact intent commit, preserves the AI reasoning, and
                    // updates the loss streak once.
                    if wrote_ahead_order && broker_order_ref.trim() != wa_coid {
                        runtime_state.pending_orders.remove(&wa_coid);
                        completed_pending_refs.insert(wa_coid.clone());
                    }
                    let (commit_id, nonce) = order_commit_pair.unwrap_or_default();
                    let now_iso = Utc::now().to_rfc3339();
                    runtime_state.record_pending_order(
                        &broker_order_ref,
                        PendingOrderRecord {
                            client_order_id: order.client_order_id.clone(),
                            symbol: order.symbol.clone(),
                            side: order.side,
                            intent_commit_id: commit_id,
                            intent_reveal_nonce: nonce,
                            close_avg_cost,
                            created_at_utc: now_iso.clone(),
                            streak_applied: false,
                            rationale: effective_rationale,
                            run_id: run_id.clone(),
                            completed: false,
                        },
                    );
                    if is_opening_entry && has_explicit_exit_plan {
                        if wrote_ahead_plan {
                            if let Ok(disk_st) = state_store.load() {
                                runtime_state.merge_external_pending_orders(
                                    &disk_st,
                                    &completed_pending_refs,
                                );
                            }
                        }
                        let existing_wa = if wrote_ahead_plan && broker_order_ref.trim() != wa_coid {
                            removed_exit_plan_keys.insert(wa_coid.clone());
                            runtime_state.pending_exit_plans.remove(&wa_coid)
                        } else {
                            None
                        };
                        let bracket_native = order.order_class == Some(OrderClass::Bracket);
                        let mut plan = PendingExitPlan {
                            entry_order_id: broker_order_ref.clone(),
                            client_order_id: order.client_order_id.clone(),
                            symbol: canonicalize_symbol(&order.symbol),
                            asset_type: order.asset_type,
                            side: order.side,
                            qty: order.quantity,
                            entry_price: order.limit_price.or(spot),
                            take_profit_price: order.take_profit_price,
                            stop_loss_price: order.stop_loss_price,
                            stop_loss_limit_price: order.stop_loss_limit_price,
                            bracket_attached_natively: bracket_native,
                            exit_order_ids: Vec::new(),
                            status: PendingExitPlanStatus::AwaitingEntryFill,
                            created_at_utc: now_iso.clone(),
                            updated_at_utc: now_iso,
                        };
                        if let Some(prev) = existing_wa {
                            for eid in prev.exit_order_ids {
                                if !eid.trim().is_empty() && !plan.exit_order_ids.contains(&eid) {
                                    plan.exit_order_ids.push(eid);
                                }
                            }
                            if prev.status != PendingExitPlanStatus::AwaitingEntryFill {
                                plan.status = prev.status;
                            }
                        }
                        runtime_state.record_pending_exit_plan(plan);
                    }
                    persist_runtime_state_with_removals(
                        &state_store,
                        &runtime_state,
                        &completed_pending_refs,
                        &removed_exit_plan_keys,
                        state_writable,
                    );
                    tracing::info!(
                        symbol = %order.symbol,
                        broker_order_ref = %broker_order_ref,
                        status = %status,
                        "order accepted by broker and resting/non-terminal; skipping phantom fill telemetry"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        symbol = %order.symbol,
                        client_order_id = %order.client_order_id,
                        error = %err,
                        "broker rejected or failed order; recording rejection and preserving telemetry for any completed fills"
                    );
                    if is_definitive_broker_rejection(&err) {
                        if wrote_ahead_order {
                            runtime_state.pending_orders.remove(&wa_coid);
                            completed_pending_refs.insert(wa_coid.clone());
                        }
                        if wrote_ahead_plan {
                            runtime_state.pending_exit_plans.remove(&wa_coid);
                            removed_exit_plan_keys.insert(wa_coid.clone());
                        }
                        if wrote_ahead_order {
                            persist_runtime_state_with_removals(
                                &state_store,
                                &runtime_state,
                                &completed_pending_refs,
                                &removed_exit_plan_keys,
                                state_writable,
                            );
                        }
                        if ledger_persisted {
                            if let Err(rm_err) = velocity_ledger.remove_entry(&order.client_order_id) {
                                tracing::warn!(
                                    error = %rm_err,
                                    "failed to remove rejected order from velocity ledger (conservative over-count)"
                                );
                            }
                        }
                    }
                    rejected_orders.push(RejectedOrder {
                        order: order.clone(),
                        code: "BROKER_ORDER_REJECTED".to_string(),
                        reason: err.to_string(),
                    });
                }
            }
        }
        persist_runtime_state_with_removals(
            &state_store,
            &runtime_state,
            &completed_pending_refs,
            &removed_exit_plan_keys,
            state_writable,
        );
    }

    let intent_commit_id = intent_commit_ids.first().cloned();

    // 11. Refresh post-trade local broker snapshot & push one-way telemetry. Post-execution
    //     telemetry is strictly best-effort: failures are logged (redacted) and never abort the
    //     cycle after orders were submitted.
    let mut post_trade_snapshot = match broker.get_account_snapshot().await {
        Ok(snap) => snap,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "post-trade get_account_snapshot failed; falling back to pre-trade snapshot to finish telemetry/history/delayed sync"
            );
            pre_snapshot.clone()
        }
    };
    let completed_at_utc = Utc::now().to_rfc3339();
    let mut fill_ids_this_cycle: BTreeSet<String> = BTreeSet::new();

    if telemetry_enabled && !fills_executed.is_empty() {
        let report = push_fills_batched(
            config,
            client,
            &run_id,
            "fills",
            execution_env_wire,
            &fills_executed,
            &fill_commit_map,
            None,
        )
        .await;
        if !report.synced_ids.is_empty() {
            broker.mark_fills_synced(&report.synced_ids).await;
            runtime_state.mark_synced(&report.synced_ids);
        }
        telemetry_errors.extend(report.errors);
    }
    for f in &fills_executed {
        fill_ids_this_cycle.insert(f.client_fill_id.clone());
    }

    // 11a. Poll broker for delayed / historical fills BEFORE building the snapshot so newly
    //      settled realized P&L & loss streaks are immediately reflected in snapshot telemetry,
    //      while deferring the HTTP `fills-sync` POST until AFTER `push_snapshot` and `push_run`
    //      so a large backlog can NEVER rate-limit starve `push_run`!
    //      Refresh any out-of-band `pending_orders` persisted concurrently (e.g. via Stage B
    //      manual approval while this cycle's AI turn was running) so their rationale hydrates.
    if !opts.dry_run && state_writable {
        if let Ok(disk_state) = state_store.load() {
            runtime_state.merge_external_pending_orders(&disk_state, &completed_pending_refs);
        }
    }
    if state_writable {
        if let Err(error) = submission_recovery::recover(
            broker, &state_store, &mut runtime_state, &velocity_ledger,
        ).await {
            tracing::error!(%error, "unable to persist delayed acknowledgment");
            journal_failure.get_or_insert(error);
        }
    }
    let mut fresh_delayed_fills: Vec<BrokerFill> = Vec::new();
    if !opts.dry_run && (telemetry_enabled || runtime_state.has_active_pending_orders()) {
        let fill_prefix = if config.sync_all_account_fills {
            None
        } else {
            Some(agent_prefix.as_str())
        };
        let mut recent_fills_res = broker.list_recent_fills(fill_prefix).await;
        // Fallback for broker fill streams (e.g. Alpaca `/v2/account/activities/FILL`) that omit
        // `client_order_id`: recover fills strictly matched by tracked `broker_order_ref` in
        // `pending_orders` or `pending_exit_plans` without ever leaking foreign account fills.
        if let Ok(ref mut prefixed_fills) = recent_fills_res {
            if fill_prefix.is_some()
                && (!runtime_state.pending_orders.is_empty()
                    || !runtime_state.pending_exit_plans.is_empty())
            {
                if let Ok(unfiltered) = broker.list_recent_fills(None).await {
                    let seen_ids: HashSet<String> = prefixed_fills
                        .iter()
                        .map(|f| f.client_fill_id.clone())
                        .collect();
                    for f in unfiltered {
                        if seen_ids.contains(&f.client_fill_id) {
                            continue;
                        }
                        let oref = f.broker_order_ref.trim();
                        let tracked_ref = !oref.is_empty()
                            && (runtime_state.pending_orders.contains_key(oref)
                                || runtime_state.replaced_exit_refs.contains_key(oref)
                                || runtime_state.pending_exit_plans.values().any(|p| {
                                    p.entry_order_id.trim() == oref
                                        || p.exit_order_ids.iter().any(|eid| eid.trim() == oref)
                                }));
                        if tracked_ref {
                            prefixed_fills.push(f);
                        }
                    }
                }
            }
        }
        match recent_fills_res {
            Ok(recent_fills) => {
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
                for mut f in recent_fills {
                    if fill_ids_this_cycle.contains(&f.client_fill_id)
                        || runtime_state.is_fill_known(&f.client_fill_id)
                        || (!telemetry_enabled
                            && runtime_state.is_fill_locally_recorded(&f.client_fill_id))
                    {
                        continue;
                    }
                    if !runtime_state.pending_orders.contains_key(&f.broker_order_ref)
                        && submission_recovery::unresolved(&runtime_state, &f.symbol, Some(f.side))
                    {
                        let lookup = broker.get_order_status(&f.broker_order_ref);
                        let status = tokio::time::timeout_at(deadline, lookup).await;
                        if !matches!(status, Ok(Ok(ref s)) if submission_recovery::independent_fill(
                            &runtime_state, s, &f.broker_order_ref, &f.symbol))
                        {
                            tracing::warn!("deferring fill until broker order identity is known");
                            continue;
                        }
                    }
                    if is_generic_or_empty_fill_rationale(&f.rationale) {
                        if let Some(saved_rationale) = runtime_state.rationale_for_fill(&f) {
                            f.rationale = saved_rationale;
                        }
                    }
                    if f.realized_pnl.is_zero() {
                        if let Some(avg_cost) = runtime_state.close_avg_cost_for_fill(&f) {
                            f.realized_pnl = compute_close_realized_pnl(&f, avg_cost);
                        }
                    }
                    if !runtime_state.is_fill_locally_recorded(&f.client_fill_id) {
                        runtime_state.apply_delayed_fill_streak(&f);
                        runtime_state.add_realized_pnl(f.realized_pnl);
                        runtime_state
                            .mark_locally_recorded(std::slice::from_ref(&f.client_fill_id));
                    }
                    fresh_delayed_fills.push(f);
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to poll recent broker fills for delayed telemetry sync; continuing cycle"
                );
            }
        }
    }
    if post_trade_snapshot.realized_pnl.is_zero()
        && !runtime_state.cumulative_realized_pnl().is_zero()
    {
        post_trade_snapshot.realized_pnl = runtime_state.cumulative_realized_pnl();
    }
    if let Some(post_obs) = runtime_state.funding_ledger.observe_snapshot(
        &post_trade_snapshot.as_of_utc,
        post_trade_snapshot.equity_nav,
        post_trade_snapshot.cash,
        post_trade_snapshot.realized_pnl,
        post_trade_snapshot.unrealized_pnl,
        None,
    ) {
        if post_obs.detected_cash_flow_usd.abs() > 1e-6 {
            cycle_net_cash_flow_usd += post_obs.detected_cash_flow_usd;
        }
        if let Ok(roi_dec) = FixedDecimal::from_f64_checked(post_obs.funded_return_pct) {
            post_trade_snapshot.roi_pct = roi_dec;
        }
        if let Ok(dd_dec) = FixedDecimal::from_f64_checked(post_obs.drawdown_pct) {
            post_trade_snapshot.drawdown_pct = dd_dec;
        }
    }
    let cycle_net_cash_flow_dec = if cycle_net_cash_flow_usd.abs() > 1e-6 {
        FixedDecimal::from_f64_checked(cycle_net_cash_flow_usd).ok()
    } else {
        None
    };

    let price_scope = price_baseline.and_then(|baseline| baseline.arm(
        &decision.run_analysis.reviewed_investments,
        effective_clock_mode,
        risk_policy.allow_extended_hours,
    ));
    // Capture UI-friendly summary metadata before `decision` fields are moved into telemetry.
    let ui_cap_dep = crate::adapters::build_capital_deployment(&post_trade_snapshot, &[]);
    let ui_posture = decision
        .run_analysis
        .capital_deployment
        .as_ref()
        .map(|c| c.posture.clone())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| ui_cap_dep.posture.clone());
    let ui_reviewed_symbols: Vec<UiReviewedSymbol> = decision
        .run_analysis
        .reviewed_investments
        .iter()
        .map(|inv| UiReviewedSymbol {
            symbol: canonicalize_symbol(&inv.symbol),
            verdict: inv.verdict.clone(),
            outcome: inv.outcome.clone(),
            conviction: inv.conviction,
            spot_price: inv.spot_price,
            decision_reason: inv.decision_reason.clone(),
        })
        .collect();

    // Ensure valid ground_truth_snapshot_id & verified baseline cited_metrics on pure stand-pat
    // cycles so deterministic / stand-pat runs never land with empty/synthetic snapshot_id and 0.0 grounding.
    if !packs_vec.is_empty() {
        let primary_id = temp_ctx.primary_ground_truth_snapshot_id();
        let cur_id = decision.ground_truth_snapshot_id.trim();
        if cur_id.is_empty()
            || (crate::adapters::is_synthetic_ground_truth_snapshot_id(cur_id)
                && !primary_id.is_empty()
                && !crate::adapters::is_synthetic_ground_truth_snapshot_id(&primary_id))
        {
            decision.ground_truth_snapshot_id = primary_id;
        }
    }
    let mut telemetry_cited_metrics = if packs_vec.is_empty() {
        decision.cited_metrics.clone()
    } else {
        filter_cited_metrics(&decision.cited_metrics, &packs_vec)
    };
    telemetry_cited_metrics.retain(|_, v| v.is_finite());
    if !dexter_report.missing_keys.is_empty() {
        let preview: Vec<&str> = dexter_report
            .missing_keys
            .iter()
            .take(16)
            .map(String::as_str)
            .collect();
        tracing::info!(
            run_id = %run_id,
            unverified_cited_count = dexter_report.missing_keys.len(),
            unverified_cited_keys = ?preview,
            "cited_metrics contained keys absent from local GroundTruthPacks"
        );
    }
    if decision.cited_metrics.is_empty()
        && telemetry_cited_metrics.is_empty()
        && orders_proposed == 0
        && !packs_vec.is_empty()
    {
        telemetry_cited_metrics = build_stand_pat_baseline_cited_metrics(&packs_vec);
        if !telemetry_cited_metrics.is_empty() {
            dexter_report = verify_grounding(&telemetry_cited_metrics, &packs_vec);
        }
    }

    if let Some(desk) = crate::mandate::Mandate::from_slug(&template.slug) {
        telemetry_cited_metrics.retain(|key, _| desk.same_desk_field(key));
    }
    if telemetry_enabled {
        let post_trade_open_orders = match broker.list_open_orders().await {
            Ok(orders) => Some(orders),
            Err(err) => {
                let msg = redact_secrets(&err.to_string(), &[]);
                tracing::warn!(
                    error = %msg,
                    "failed to list post-trade open orders for bracket protection telemetry; marking unreported"
                );
                None
            }
        };
        match build_snapshot_request(
            &config.agent_id,
            &format!("snap-{run_id}"),
            execution_env_wire,
            &post_trade_snapshot,
            cycle_net_cash_flow_dec,
            post_trade_open_orders.as_deref(),
        ) {
            Ok(snap_req) => {
                if let Err(err) = client.push_snapshot(&config.agent_id, &snap_req).await {
                    let msg = redact_secrets(&err.to_string(), &[]);
                    tracing::warn!(error = %msg, "snapshot telemetry push failed; continuing");
                    telemetry_errors.push(format!("snapshot push failed: {msg}"));
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "snapshot telemetry encoding failed; continuing");
                telemetry_errors.push(format!("snapshot encoding failed: {err}"));
            }
        }

        sanitize_run_analysis_floats(&mut decision.run_analysis);

        let skip_closed_run_telemetry =
            (maintenance || skip_non_tradeable_llm) && orders_proposed == 0 && fills_executed.is_empty();
        if skip_closed_run_telemetry {
            tracing::info!(
                run_id = %run_id,
                session = %active_session,
                "skipping telemetry/runs push for a cycle without a decision (snapshot and config delivery tracked separately)"
            );
        } else {
            // Best-effort cross-replica ground-truth persistence strictly AFTER DLP and ONLY when
            // telemetry is enabled: ensures server-side ingest on another replica can verify any `gt_`
            // snapshot ID or cited ground-truth metrics without altering `snapshot_id` or failing
            // the cycle on older replicas that return 403/404/405/501/503.
            if platform_enabled && !platform_unreachable && pipeline_rt.snapshots.can_persist() {
                let mut persist_syms: BTreeSet<String> = BTreeSet::new();
                let snap_id = decision.ground_truth_snapshot_id.trim();
                if snap_id.starts_with("gt_") {
                    for (gt_key, pack) in &temp_ctx.ground_truth {
                        if pack.snapshot_id.trim() == snap_id {
                            let sym = if !pack.symbol.trim().is_empty() {
                                canonicalize_symbol(&pack.symbol)
                            } else {
                                canonicalize_symbol(gt_key)
                            };
                            if !sym.is_empty() {
                                persist_syms.insert(sym);
                            }
                        }
                    }
                }
                for metric_key in telemetry_cited_metrics.keys() {
                    if let Some((canon_prefix, _)) =
                        crate::symbols::split_cited_metric_key(metric_key)
                    {
                        for (gt_key, pack) in &temp_ctx.ground_truth {
                            if crate::adapters::is_synthetic_ground_truth_snapshot_id(
                                &pack.snapshot_id,
                            ) {
                                continue;
                            }
                            let pack_sym = if !pack.symbol.trim().is_empty() {
                                canonicalize_symbol(&pack.symbol)
                            } else {
                                canonicalize_symbol(gt_key)
                            };
                            if !pack_sym.is_empty()
                                && (pack_sym == canon_prefix
                                    || canonicalize_symbol(gt_key) == canon_prefix)
                            {
                                persist_syms.insert(pack_sym);
                            }
                        }
                    }
                }
                for sym in persist_syms {
                    if let Err(err) = client.persist_ground_truth(&sym).await {
                        match err {
                            ref failure if pipeline_rt.snapshots.stop_on_failure(failure) => {
                                tracing::debug!(
                                    symbol = %sym,
                                    error = %err,
                                    "platform POST ground-truth persistence unsupported/unavailable on replica; skipping remaining persistence calls"
                                );
                                break;
                            }
                            QuantVibeClientError::HttpStatus { status: 404, .. } => {
                                tracing::debug!(
                                    symbol = %sym,
                                    "ground-truth symbol not found during best-effort POST persistence; continuing"
                                );
                            }
                            other => {
                                let msg = redact_secrets(&other.to_string(), &[]);
                                tracing::warn!(
                                    symbol = %sym,
                                    error = %msg,
                                    "best-effort ground-truth POST persistence failed; continuing"
                                );
                            }
                        }
                    }
                }
            }

            let extra_secrets = collect_telemetry_extra_secrets();
            let extra_refs: Vec<&str> = extra_secrets.iter().map(String::as_str).collect();
            let bounded_tool_names = build_telemetry_tool_names(&tool_names, &extra_refs);
            let bounded_trajectory_json = build_telemetry_trajectory_json(&trajectory, &extra_refs);
            let run_req = TelemetryRunRequest {
                agent_id: config.agent_id.clone(),
                idempotency_key: format!("run-{run_id}"),
                run_id: run_id.clone(),
                execution_env: execution_env_wire,
                run_analysis: decision.run_analysis,
                template_id: template.slug.clone(),
                template_version: template.version.clone(),
                template_sha256: template.content_sha256.clone(),
                ground_truth_snapshot_id: decision.ground_truth_snapshot_id,
                cited_metrics: telemetry_cited_metrics,
                started_at_utc,
                completed_at_utc,
                tool_calls_count,
                tool_names: bounded_tool_names,
                web_searches_count,
                trajectory_json: bounded_trajectory_json,
            };
            if let Err(err) = client.push_run(&config.agent_id, &run_req).await {
                let msg = redact_secrets(&err.to_string(), &[]);
                tracing::warn!(error = %msg, "run telemetry push failed; continuing");
                telemetry_errors.push(format!("run push failed: {msg}"));
            }
        }

        // Sync active non-secret local configuration snapshot to Cloud UI on every cycle.
        let strict_swarm_only = env_is_truthy("QUANTVIBE_STRICT_SWARM_ONLY");
        let cfg_req = build_config_sync_request(
            config,
            false,
            is_kill_switch_active(config),
            strict_swarm_only,
            None,
            "cycle",
        );
        if let Err(err) = client.push_config(&config.agent_id, &cfg_req).await {
            match err {
                QuantVibeClientError::HttpStatus { status: 404 | 405, .. } => {
                    tracing::debug!("platform server does not yet expose /telemetry/config; skipping");
                }
                other => {
                    let msg = redact_secrets(&other.to_string(), &[]);
                    tracing::warn!(error = %msg, "config sync push failed; continuing");
                    telemetry_errors.push(format!("config sync failed: {msg}"));
                }
            }
        }
    }

    // 11b. Delayed (resting-order / historical) fill HTTP sync AFTER `push_snapshot` & `push_run`
    //      so catch-up batches can never rate-limit starve core run telemetry.
    let mut delayed_fills_synced: usize = 0;
    let mut synced_delayed_fills_for_ui: Vec<BrokerFill> = Vec::new();
    if !opts.dry_run && !fresh_delayed_fills.is_empty() {
        if telemetry_enabled {
            let mut delayed_commit_map: BTreeMap<String, (String, String)> = BTreeMap::new();
            // Each pre-committed intent can only be revealed to a single fill; when an order
            // settles via multiple partial fills in one batch, only the first fill claims the
            // commit pair so subsequent partial fills are not rejected with 422 intent_reveal_mismatch.
            let mut claimed_commits: HashSet<String> = HashSet::new();
            for f in &fresh_delayed_fills {
                if let Some(pair) = runtime_state.commit_for_fill(f) {
                    if claimed_commits.insert(pair.0.clone()) {
                        delayed_commit_map.insert(f.client_fill_id.clone(), pair);
                    }
                }
            }
            let report = push_fills_batched(
                config,
                client,
                &run_id,
                "fills-sync",
                execution_env_wire,
                &fresh_delayed_fills,
                &delayed_commit_map,
                Some(DelayedSyncBudget::default()),
            )
            .await;
            delayed_fills_synced = report.synced_ids.len();
            if !report.synced_ids.is_empty() {
                broker.mark_fills_synced(&report.synced_ids).await;
                runtime_state.mark_synced(&report.synced_ids);
                runtime_state.mark_locally_recorded(&report.synced_ids);
            }
            if !report.unverifiable_ids.is_empty() {
                runtime_state.mark_unverifiable(&report.unverifiable_ids);
            }
            let synced_set: BTreeSet<&String> = report.synced_ids.iter().collect();
            let done: BTreeSet<&String> = report
                .synced_ids
                .iter()
                .chain(report.unverifiable_ids.iter())
                .collect();
            for f in &fresh_delayed_fills {
                if synced_set.contains(&f.client_fill_id) {
                    synced_delayed_fills_for_ui.push(f.clone());
                }
                if done.contains(&f.client_fill_id) {
                    runtime_state.complete_pending_order(&f.broker_order_ref);
                    completed_pending_refs.insert(f.broker_order_ref.trim().to_string());
                }
            }
            telemetry_errors.extend(report.errors);
        } else {
            let local_ids: Vec<String> = fresh_delayed_fills
                .iter()
                .map(|f| f.client_fill_id.clone())
                .collect();
            runtime_state.mark_locally_recorded(&local_ids);
            for f in &fresh_delayed_fills {
                synced_delayed_fills_for_ui.push(f.clone());
                runtime_state.complete_pending_order(&f.broker_order_ref);
                completed_pending_refs.insert(f.broker_order_ref.trim().to_string());
            }
        }
    }

    persist_runtime_state_with_removals(
        &state_store,
        &runtime_state,
        &completed_pending_refs,
        &removed_exit_plan_keys,
        state_writable,
    );

    for rej in &rejected_orders {
        tracing::warn!(
            run_id = %run_id,
            symbol = %rej.order.symbol,
            side = %rej.order.side.as_wire_str(),
            code = %rej.code,
            reason = %rej.reason,
            "order rejected during cycle validation/execution"
        );
    }

    let summary = CycleSummary {
        price_scope,
        news_scope: crate::news_review::Scope::new_with_bracket(
            config,
            &watched_symbols,
            &post_trade_snapshot,
            effective_clock_mode,
            risk_policy.allow_extended_hours,
            risk_policy.require_bracket_on_entry,
        ),
        run_id,
        agent_id: config.agent_id.clone(),
        template_slug: template.slug,
        template_version: template.version,
        template_sha256: template.content_sha256,
        adapter: if maintenance { "maintenance" } else { adapter.name() }.to_string(),
        broker: broker.name().to_string(),
        dry_run: opts.dry_run,
        telemetry_pushed: telemetry_enabled && telemetry_errors.is_empty(),
        intent_commit_id,
        intent_commit_ids,
        orders_proposed,
        orders_approved: if opts.dry_run {
            approved_orders.len()
        } else {
            submit_attempts
        },
        orders_cancelled,
        orders_skipped_duplicate,
        orders_adjusted,
        orders_pending,
        unprotected_holdings,
        orders_pending_approval,
        orders_rejected: rejected_orders,
        permission_feedback,
        permission_verdicts,
        permission_adaptation_attempts,
        fills_executed,
        delayed_fills_synced,
        telemetry_errors,
        subscription_warnings,
        dexter_report,
        post_trade_snapshot,
        tool_calls_count,
        tool_names,
        web_searches_count,
    };

    if !opts.dry_run {
        UiHistoryStore::from_config(config).record_cycle(
            &summary,
            &synced_delayed_fills_for_ui,
            ui_cap_dep.invested_pct,
            ui_cap_dep.cash_pct,
            &ui_posture,
            ui_reviewed_symbols,
        );
    }

    if !opts.dry_run {
        crate::notify::notify_cycle_summary(config, &summary).await;
    }

    if let Some(error) = journal_failure {
        return Err(EngineError::Io(error));
    }
    Ok(summary)
}

fn is_generic_or_empty_fill_rationale(rationale: &str) -> bool {
    let trimmed = rationale.trim();
    trimmed.is_empty()
        || trimmed.starts_with("Synced Alpaca ")
        || trimmed.starts_with("Synced trade_gateway ")
}

fn truncate_concise_rationale(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let take = max_chars.saturating_sub(3);
    let prefix: String = trimmed.chars().take(take).collect();
    format!("{}...", prefix.trim_end())
}

/// Resolves the best human-readable AI rationale to attach to a submitted order / delayed fill:
/// prefers the explicit `order.rationale`, falling back to a concise run thesis for the symbol
/// (`reviewed_investments.decision_reason` / `opinion_summary`), then `capital_deployment.rationale`,
/// then the final `thinking_process` conclusion/reasoning.
fn resolve_order_rationale(
    order: &OrderIntent,
    run_analysis: &crate::wire::AutoTradeRunAnalysisProto,
) -> String {
    let explicit = order.rationale.trim();
    if !explicit.is_empty() {
        return explicit.to_string();
    }
    if let Some(inv) = run_analysis
        .reviewed_investments
        .iter()
        .find(|inv| symbols_equal(&inv.symbol, &order.symbol))
    {
        if !inv.decision_reason.trim().is_empty() {
            return truncate_concise_rationale(&inv.decision_reason, 280);
        }
        if !inv.opinion_summary.trim().is_empty() {
            return truncate_concise_rationale(&inv.opinion_summary, 280);
        }
    }
    if let Some(ref cd) = run_analysis.capital_deployment {
        if !cd.rationale.trim().is_empty() {
            return truncate_concise_rationale(&cd.rationale, 280);
        }
    }
    for step in run_analysis.thinking_process.iter().rev() {
        if !step.conclusion.trim().is_empty() {
            return truncate_concise_rationale(&step.conclusion, 280);
        }
        if !step.reasoning.trim().is_empty() {
            return truncate_concise_rationale(&step.reasoning, 280);
        }
    }
    String::new()
}

fn persist_turbo_demotion_sentinel(config: &AgentConfig, now_utc: DateTime<Utc>) {
    let path = crate::state::resolve_sentinel_path(
        config,
        config.turbo_revoke_file.as_deref(),
        "QUANTVIBE_TURBO_REVOKE_FILE",
        "turbo_revoked",
    );
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
        }
    }
    let body = format!(
        "revoked_at_utc={}\nreason=auto_demoted\n",
        now_utc.to_rfc3339()
    );
    if let Err(err) = fs::write(&path, body) {
        tracing::error!(
            path = %path.display(),
            error = %err,
            "failed to persist Turbo auto-demotion sentinel"
        );
    } else {
        tracing::warn!(
            path = %path.display(),
            "persisted Turbo auto-demotion sentinel; subsequent cycles remain demoted until explicitly restored"
        );
    }
}

fn persist_runtime_state(
    store: &RuntimeStateStore,
    state: &AgentRuntimeState,
    completed_pending_refs: &BTreeSet<String>,
    writable: bool,
) {
    persist_runtime_state_with_removals(
        store,
        state,
        completed_pending_refs,
        &BTreeSet::new(),
        writable,
    );
}

fn write_runtime_state(
    store: &RuntimeStateStore,
    state: &AgentRuntimeState,
    completed_pending_refs: &BTreeSet<String>,
    removed_exit_plan_keys: &BTreeSet<String>,
) -> std::io::Result<()> {
    store.update(|disk| merge_runtime_state(disk, state, completed_pending_refs, removed_exit_plan_keys))
        .map(|_| ())
}

fn merge_runtime_state(
    disk: &mut AgentRuntimeState,
    state: &AgentRuntimeState,
    completed_pending_refs: &BTreeSet<String>,
    removed_exit_plan_keys: &BTreeSet<String>,
) {
    for key in removed_exit_plan_keys {
        disk.pending_exit_plans.remove(key);
    }
    let mut merged = state.clone();
    merged.merge_external_pending_orders(disk, completed_pending_refs);
    *disk = merged;
}

fn persist_runtime_state_with_removals(
    store: &RuntimeStateStore,
    state: &AgentRuntimeState,
    completed_pending_refs: &BTreeSet<String>,
    removed_exit_plan_keys: &BTreeSet<String>,
    writable: bool,
) {
    if !writable {
        return;
    }
    let res = write_runtime_state(store, state, completed_pending_refs, removed_exit_plan_keys);
    if let Err(err) = res {
        tracing::warn!(
            path = %store.path().display(),
            error = %err,
            "failed to persist runtime state (fill-sync cursor / commits / streaks)"
        );
    }
}

/// Anti-conviction-gaming clamp on the retry turn: `min(original, revised)` for symbols seen on
/// Turn 0, and conviction `0` for any symbol first introduced on the retry.
pub fn clamp_retry_convictions(
    retry_decision: &mut AdapterDecision,
    orig_convictions: &BTreeMap<String, i32>,
) {
    for inv in &mut retry_decision.run_analysis.reviewed_investments {
        let s = canonicalize_symbol(&inv.symbol);
        inv.conviction = match orig_convictions.get(&s) {
            Some(&orig_c) => clamp_retry_conviction(orig_c, inv.conviction),
            None => 0,
        };
    }
}

/// Effective conviction for Stage B: on the retry turn (`upper_bounds` present) a symbol that had
/// no Turn-0 conviction is bounded to `0`.
fn bounded_conviction(
    raw: Option<i32>,
    symbol: &str,
    upper_bounds: Option<&BTreeMap<String, i32>>,
) -> Option<i32> {
    let Some(bounds) = upper_bounds else {
        return raw;
    };
    match bounds.get(&canonicalize_symbol(symbol)) {
        Some(&orig_c) => Some(clamp_retry_conviction(orig_c, raw.unwrap_or(orig_c))),
        None => Some(0),
    }
}

struct PendingReviewItem {
    order: OrderIntent,
    observed_spot: FixedDecimal,
    exposure_notional: FixedDecimal,
    verdict: PermissionVerdict,
    sector: Option<String>,
    industry: Option<String>,
}

struct PipelineEvaluation {
    now_utc: chrono::DateTime<Utc>,
    market_clock: MarketClock,
    open_orders: Vec<OpenOrder>,
    pre_snapshot: AccountSnapshot,
    spot_prices: BTreeMap<String, FixedDecimal>,
    live_quotes: BTreeMap<String, LiveQuote>,
    asset_specs: BTreeMap<String, AssetSpec>,
    daily_stats: Option<DailyOrderStats>,
    packs_vec: Vec<GroundTruthPackProto>,
    dexter_report: DexterReport,
    /// True when Dexter actually gated Stage A-approved orders this turn.
    dexter_gated: bool,
    approved_orders: Vec<OrderIntent>,
    rejected_orders: Vec<RejectedOrder>,
    pending_review_items: Vec<PendingReviewItem>,
    permission_feedback: Vec<PermissionFeedback>,
    permission_verdicts: Vec<PermissionVerdict>,
    /// Batch-aware pro-forma risk effect per `client_order_id` (reused for the ledger entry).
    risk_effect_by_coid: BTreeMap<String, PermissionRiskEffect>,
    /// Orders whose Stage B grant came from Turbo Mode (re-checked against revocation pre-submit).
    turbo_granted_coids: BTreeSet<String>,
}

/// Evaluates Stage A hard risk/preflight + Dexter <= 1.0% grounding + Stage B TradePermissionPolicy v2
/// from scratch for an adapter decision turn (used identically on Turn 0 AND bounded 1-retry adaptation!).
#[allow(clippy::too_many_arguments)]
async fn evaluate_decision_pipeline(
    config: &AgentConfig,
    client: &QuantVibeClient,
    broker: &dyn Broker,
    risk_policy: &RiskPolicy,
    market_clock: &MarketClock,
    approval_queue: &ApprovalQueue,
    velocity_ledger: &VelocityLedger,
    agent_prefix: &str,
    run_id: &str,
    attempt_idx: usize,
    temp_ctx: &mut CycleContext,
    decision: &mut AdapterDecision,
    mut open_orders: Vec<OpenOrder>,
    mut pre_snapshot: AccountSnapshot,
    managed_set: Option<&BTreeSet<String>>,
    rt: &mut PipelineRuntime,
    prefetched_asset_specs: &BTreeMap<String, AssetSpec>,
    conviction_upper_bounds: Option<&BTreeMap<String, i32>>,
) -> Result<PipelineEvaluation, EngineError> {
    let kill_switch_active = rt.kill_switch_active;
    let turbo_revoked = rt.turbo_revoked;
    // P0-1: Unconditionally overwrite every proposed order's `client_order_id` with our
    // deterministic agent-scoped ID (`qv-{sha256(agent_id)[..8]}-{det_hash20}`).
    let cycle_tag = if attempt_idx == 0 {
        run_id.to_string()
    } else {
        format!("{run_id}-adapt{attempt_idx}")
    };
    for (idx, ord) in decision.orders.iter_mut().enumerate() {
        ord.symbol = canonicalize_symbol(&ord.symbol);
        ord.client_order_id = compute_agent_client_order_id(&config.agent_id, &cycle_tag, idx, ord);
    }

    // Fetch verified GroundTruthPacks and desk cards (sector/industry metadata) for any
    // traded, reviewed, or cited symbols not yet fetched (skipped cleanly in standalone or
    // platform-offline mode, then hydrated directly from live broker quotes).
    let mut decision_syms = collect_decision_symbols(decision);
    if crate::mandate::Mandate::from_slug(&temp_ctx.template.slug) == Some(crate::mandate::Mandate::LongTerm) {
        decision_syms.extend(decision.orders.iter().filter(|o| o.asset_type == AssetType::Option)
            .map(|o| crate::risk::symbol_underlying_root(&o.symbol)));
    }
    let hydrated_occ_syms: BTreeSet<String> = temp_ctx
        .ground_truth
        .values()
        .flat_map(|p| p.hydrated_options.iter())
        .map(|o| canonicalize_symbol(&o.occ_symbol))
        .filter(|s| !s.is_empty())
        .collect();
    let pre_turn_gt_syms: BTreeSet<String> = temp_ctx
        .ground_truth
        .keys()
        .map(|s| canonicalize_symbol(s))
        .filter(|s| !s.is_empty())
        .collect();
    let pre_turn_quotes = temp_ctx.quotes.clone();
    let mut missing_quote_syms: Vec<String> = Vec::new();
    let mut gt_sub_blocked = rt.gt_sub_blocked;
    let mut dc_sub_blocked = rt.dc_sub_blocked;
    let mut platform_unreachable = rt.platform_unreachable;
    let mut gt_fetch_failed_dec = false;
    if rt.platform_enabled && !platform_unreachable {
        for sym in &decision_syms {
            // Skip redundant equity ground-truth/desk-card/quote fetches for OCC option symbols
            // already pre-hydrated in `ground_truth[*].hydrated_options`.
            if hydrated_occ_syms.contains(sym) {
                continue;
            }
            if !rt.quotes_sub_blocked && !temp_ctx.quotes.contains_key(sym) {
                missing_quote_syms.push(sym.clone());
            }
            if !gt_sub_blocked && !platform_unreachable && !temp_ctx.ground_truth.contains_key(sym)
            {
                let gt_res = rt.snapshots.fetch(client, sym).await;
                match gt_res {
                    Ok(pack) => {
                        temp_ctx.ground_truth.insert(sym.clone(), pack);
                    }
                    Err(err) => {
                        if is_subscription_required(&err) {
                            tracing::warn!(symbol = %sym, warning = %err, "QuantVibe Intel pack required for ground truth (HTTP 402)");
                            gt_sub_blocked = true;
                        } else if is_platform_unreachable(&err) {
                            platform_unreachable = true;
                            gt_fetch_failed_dec = true;
                            tracing::warn!(symbol = %sym, error = %err, "QuantVibe platform unreachable; hydrating decision symbol from broker quotes");
                            break;
                        } else {
                            tracing::debug!(symbol = %sym, error = %err, "ground truth unavailable for decision symbol");
                        }
                    }
                }
            }
            if !dc_sub_blocked && !platform_unreachable {
                if let std::collections::btree_map::Entry::Vacant(entry) =
                    temp_ctx.desk_cards.entry(sym.clone())
                {
                    let sym_ref = entry.key().clone();
                    match crate::mandate::fetch_card(client, &temp_ctx.template.slug, &sym_ref).await {
                        Ok(card) => {
                            entry.insert(card);
                        }
                        Err(err) => {
                            if is_subscription_required(&err) {
                                tracing::warn!(symbol = %sym_ref, warning = %err, "QuantVibe Intel pack required for desk card (HTTP 402)");
                                dc_sub_blocked = true;
                            } else if is_platform_unreachable(&err) {
                                platform_unreachable = true;
                                break;
                            } else {
                                tracing::debug!(symbol = %sym_ref, error = %err, "desk card unavailable for decision symbol");
                            }
                        }
                    }
                }
            }
        }
        // Live bid/ask quotes for traded symbols outside the initial universe (freshness/spread gates).
        let order_syms_missing_quotes: Vec<String> = missing_quote_syms
            .into_iter()
            .filter(|s| decision.orders.iter().any(|o| o.symbol == *s))
            .collect();
        if !order_syms_missing_quotes.is_empty() && !platform_unreachable {
            match fetch_quotes_chunked(client, &order_syms_missing_quotes).await {
                Ok(extra) => temp_ctx.quotes.extend(extra),
                Err(err) => {
                    tracing::debug!(error = %err, "live platform quotes unavailable for decision symbols");
                }
            }
        }
    }
    let decision_syms_vec: Vec<String> = decision_syms.into_iter().collect();
    let dec_position_marks = position_marks_map(&pre_snapshot);
    let clamped_quote_age_secs = clamp_quote_age_secs(risk_policy.max_quote_age_seconds);
    hydrate_from_broker_quotes(
        broker,
        &decision_syms_vec,
        &mut temp_ctx.quotes,
        &mut temp_ctx.ground_truth,
        &dec_position_marks,
        None,
        clamped_quote_age_secs,
        false,
    )
    .await;
    let post_turn_now = Utc::now();
    // Reconcile only packs fetched AFTER the model turn (never shifting pre-turn packs):
    // prefer the fresh quote already present pre-turn, falling back to post-turn hydrated quotes.
    let newly_fetched_gt_syms: BTreeSet<String> = temp_ctx
        .ground_truth
        .keys()
        .map(|s| canonicalize_symbol(s))
        .filter(|s| !s.is_empty() && !pre_turn_gt_syms.contains(s))
        .collect();
    if !newly_fetched_gt_syms.is_empty() {
        sync_ground_truth_spots_from_quotes(
            &temp_ctx.quotes,
            &mut temp_ctx.ground_truth,
            &hydrated_occ_syms,
            post_turn_now,
            clamped_quote_age_secs,
            Some(&newly_fetched_gt_syms),
        );
        sync_ground_truth_spots_from_quotes(
            &pre_turn_quotes,
            &mut temp_ctx.ground_truth,
            &hydrated_occ_syms,
            post_turn_now,
            clamped_quote_age_secs,
            Some(&newly_fetched_gt_syms),
        );
    }
    {
        let primary_id = temp_ctx.primary_ground_truth_snapshot_id();
        let cur_id = decision.ground_truth_snapshot_id.trim();
        if cur_id.is_empty()
            || (crate::adapters::is_synthetic_ground_truth_snapshot_id(cur_id)
                && !primary_id.is_empty()
                && !crate::adapters::is_synthetic_ground_truth_snapshot_id(&primary_id))
        {
            decision.ground_truth_snapshot_id = primary_id;
        }
    }
    let mut spot_prices = temp_ctx.spot_prices_map();

    // P0-2: Refresh open_orders and pre_snapshot AFTER adapter returns
    if !decision.orders.is_empty() {
        open_orders = broker.list_open_orders().await?;
        pre_snapshot = broker.get_account_snapshot().await?;
        rt.funding_ledger
            .apply_to_pre_snapshot(&mut pre_snapshot, rt.cumulative_realized_pnl);
    }

    // P0-10: Fetch `/v2/assets/{symbol}` for every proposed order symbol (fail-closed if unavailable)
    let mut asset_specs: BTreeMap<String, AssetSpec> = BTreeMap::new();
    let unique_order_syms: BTreeSet<String> = decision
        .orders
        .iter()
        .map(|o| canonicalize_symbol(&o.symbol))
        .filter(|s| !s.is_empty())
        .collect();
    for sym in &unique_order_syms {
        if let Some(cached) = prefetched_asset_specs.get(sym) {
            asset_specs.insert(sym.clone(), cached.clone());
            continue;
        }
        match broker.get_asset_spec(sym).await {
            Ok(spec) => {
                asset_specs.insert(sym.clone(), spec);
            }
            Err(err) => {
                tracing::warn!(
                    symbol = %sym,
                    error = %err,
                    "failed to fetch broker /v2/assets spec; marking symbol untradable fail-closed"
                );
                asset_specs.insert(
                    sym.clone(),
                    AssetSpec {
                        symbol: sym.clone(),
                        status: "unavailable".to_string(),
                        tradable: false,
                        marginable: false,
                        shortable: false,
                        easy_to_borrow: false,
                        fractionable: false,
                        asset_class: "unknown".to_string(),
                        name: String::new(),
                        overnight_tradable: false,
                    },
                );
            }
        }
    }

    let refreshed_clock;
    let active_market_clock = if rt.now_override.is_none() {
        match broker.get_market_clock().await {
            Ok(clk) => {
                refreshed_clock = clk;
                &refreshed_clock
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed to refresh market_clock before Stage A; reusing cycle-start clock"
                );
                market_clock
            }
        }
    } else {
        market_clock
    };
    let now_utc = rt.now_override.unwrap_or_else(Utc::now);
    let schedule_mode = config.effective_schedule_mode();
    let effective_clock_mode =
        resolve_effective_schedule_mode(schedule_mode, Some(active_market_clock));
    let market_session = infer_us_market_session_with_mode(
        now_utc,
        Some(active_market_clock),
        effective_clock_mode,
    );

    // Pre-Stage-A Extended-Hours Normalization:
    // 1. During PreMarket | AfterHours | Overnight when `allow_extended_hours` is enabled,
    //    auto-normalize whole-share equity/ETF LIMIT orders to `extended_hours = true` and
    //    `time_in_force = Some("day")` — ONLY for non-bracket orders, and when
    //    `require_bracket_on_entry` is active, ONLY for strictly risk-reducing closing orders!
    //    For opening orders, explicit non-day TIF (e.g. `gtc`) is NEVER mutated so invalid
    //    opening orders still fail Stage A cleanly; for strictly risk-reducing closing orders
    //    (e.g. across a Regular -> AfterHours boundary), `gtc` is safely normalized to `day`.
    // 2. During Regular hours, if a complex order (`bracket`/`oto`/`oco`) carried stale
    //    `extended_hours = true` (e.g. across a PreMarket -> Regular boundary), clear `extended_hours = false`.
    if risk_policy.allow_extended_hours && market_session.is_extended_hours() {
        for ord in &mut decision.orders {
            if ord
                .order_class
                .is_some_and(|c| c != crate::risk::OrderClass::Simple)
            {
                continue;
            }
            let ord_sym = canonicalize_symbol(&ord.symbol);
            let held_qty = pre_snapshot
                .positions
                .iter()
                .filter(|p| canonicalize_symbol(&p.symbol) == ord_sym)
                .fold(FixedDecimal::ZERO, |acc, p| {
                    acc.checked_add(p.quantity).unwrap_or(acc)
                });
            let is_closing = match ord.side {
                OrderSide::Sell => {
                    held_qty.is_positive()
                        && ord.quantity <= held_qty
                        && ord.position_intent != Some(crate::risk::PositionIntentKind::SellToOpen)
                }
                OrderSide::Buy => {
                    held_qty.is_negative()
                        && ord.quantity <= held_qty.abs().unwrap_or(FixedDecimal::ZERO)
                        && ord.position_intent != Some(crate::risk::PositionIntentKind::BuyToOpen)
                }
            };
            if risk_policy.require_bracket_on_entry && !is_closing {
                continue;
            }
            let is_equity_or_etf = matches!(ord.asset_type, AssetType::Equity | AssetType::Etf)
                && parse_occ_option_symbol_full(&ord.symbol).is_none();
            let tif_raw = ord
                .time_in_force
                .as_deref()
                .map(str::trim)
                .unwrap_or("");
            let tif_normalizable = tif_raw.is_empty()
                || tif_raw.eq_ignore_ascii_case("day")
                || (is_closing && tif_raw.eq_ignore_ascii_case("gtc"));
            if is_equity_or_etf
                && ord.order_type == OrderType::Limit
                && ord.quantity.is_whole_integer()
                && ord.quantity.is_positive()
                && tif_normalizable
            {
                if !ord.extended_hours {
                    ord.extended_hours = true;
                }
                if tif_raw.is_empty() || (is_closing && tif_raw.eq_ignore_ascii_case("gtc")) {
                    ord.time_in_force = Some("day".to_string());
                }
            }
        }
    } else if market_session == MarketSession::Regular {
        for ord in &mut decision.orders {
            if ord.extended_hours
                && ord
                    .order_class
                    .is_some_and(|c| c != crate::risk::OrderClass::Simple)
                && matches!(ord.asset_type, AssetType::Equity | AssetType::Etf)
                && parse_occ_option_symbol_full(&ord.symbol).is_none()
            {
                ord.extended_hours = false;
            }
        }
    }
    let session_start_utc = today_et_session_start_utc(now_utc);
    let daily_stats = if !decision.orders.is_empty() {
        match broker.get_daily_order_stats(&session_start_utc).await {
            Ok(stats) => Some(stats),
            Err(err) if broker.is_live() => return Err(EngineError::Broker(err)),
            Err(err) => {
                tracing::debug!(error = %err, "daily order stats unavailable on paper/mock broker");
                None
            }
        }
    } else {
        None
    };

    // P1-8: populated live bid/ask quotes (platform + Alpaca/gateway latest quotes + hydrated
    // option bid/ask) so STALE_QUOTE / CROSSED_QUOTE / EXCESSIVE_QUOTE_SPREAD fire reliably,
    // and BOTH paper & live collars/sizing use real two-sided live quotes instead of stale marks.
    let order_syms_vec: Vec<String> = unique_order_syms.iter().cloned().collect();
    let mut live_quotes =
        build_stage_a_live_quotes_at(&temp_ctx.quotes, broker, &order_syms_vec, rt.now_override)
            .await;
    let now_utc = rt.now_override.unwrap_or_else(Utc::now);
    for chain in temp_ctx.option_chains.values() {
        for opt in chain.all_contracts() {
            let Some(ts) = opt.quote_as_of_utc.as_deref().filter(|ts| {
                quote_time_is_fresh(ts, now_utc, clamped_quote_age_secs)
            }) else { continue };
            let key = canonicalize_symbol(&opt.occ_symbol);
            let existing_has_two_sided = live_quotes.get(&key).is_some_and(|q| {
                q.bid_price.is_some_and(|p| p.is_positive())
                    && q.ask_price.is_some_and(|p| p.is_positive())
            });
            if key.is_empty() || existing_has_two_sided {
                continue;
            }
            let bid_price = opt
                .bid
                .and_then(|b| FixedDecimal::from_f64_checked(b).ok())
                .filter(|d| d.is_positive());
            let ask_price = opt
                .ask
                .and_then(|a| FixedDecimal::from_f64_checked(a).ok())
                .filter(|d| d.is_positive());
            let last_price = FixedDecimal::from_f64_checked(opt.mark)
                .ok()
                .filter(|d| d.is_positive());
            if bid_price.is_some() && ask_price.is_some() {
                live_quotes.insert(
                    key.clone(),
                    LiveQuote {
                        symbol: key,
                        bid_price,
                        ask_price,
                        last_price,
                        timestamp_utc: Some(ts.to_owned()),
                    },
                );
            }
        }
    }
    for (sym, q) in &live_quotes {
        if let Some(fresh_px) = live_quote_mid_or_last(q) {
            let has_two_sided = q.bid_price.is_some_and(|p| p.is_positive())
                && q.ask_price.is_some_and(|p| p.is_positive());
            if broker.is_live() || has_two_sided || !spot_prices.contains_key(sym) {
                spot_prices.insert(sym.clone(), fresh_px);
            }
        }
    }
    let option_contracts_map = temp_ctx.hydrated_option_contracts_map();
    let effective_gt_unavailable = rt.ground_truth_unavailable
        || (risk_policy
            .block_entries_on_ground_truth_unavailable
            .unwrap_or(rt.platform_enabled)
            && rt.platform_enabled
            && gt_fetch_failed_dec);
    let risk_ctx = RiskEvalContext {
        now_utc,
        open_orders: &open_orders,
        agent_order_prefix: Some(agent_prefix),
        market_clock: Some(active_market_clock),
        asset_specs: &asset_specs,
        live_quotes: &live_quotes,
        daily_stats: daily_stats.as_ref(),
        kill_switch_active,
        kill_switch_allow_risk_reducing: config.kill_switch_allow_risk_reducing,
        is_live: broker.is_live(),
        managed_symbols_allowlist: managed_set,
        schedule_mode: effective_clock_mode,
        broker_supports_bracket_orders: rt.broker_supports_bracket_orders,
        wash_sale_cooldowns: &temp_ctx.wash_sale_cooldowns,
        wash_sale_history_unavailable: rt.wash_sale_history_unavailable,
        same_session_closed: &temp_ctx.same_session_closed,
        require_live_option_quotes: true,
        market_cycle: temp_ctx.market_cycle.as_ref(),
        option_contracts: &option_contracts_map,
        quotes: Some(&temp_ctx.quotes),
        ground_truth: Some(&temp_ctx.ground_truth),
        desk_cards: Some(&temp_ctx.desk_cards),
        ground_truth_unavailable: effective_gt_unavailable,
        symbol_cooldowns: &rt.symbol_cooldowns,
        ..Default::default()
    };

    // 5. Stage A — Hard Deterministic Risk & Preflight Gate
    let risk_eval = evaluate_for_mandate(
        risk_policy,
        &pre_snapshot,
        &spot_prices,
        decision.orders.clone(),
        &risk_ctx,
        crate::mandate::Mandate::from_slug(&temp_ctx.template.slug),
    );
    let mut approved_orders = Vec::with_capacity(risk_eval.approved.len());
    let mut rejected_orders = risk_eval.rejected;
    for ord in risk_eval.approved {
        let spot_px = spot_prices.get(&ord.symbol).copied();
        if let Err(reason) = crate::cycle_guards::validate_discretionary_close_payoff(
            &ord,
            &pre_snapshot,
            spot_px,
            &open_orders,
            &rt.pending_exit_plans,
            risk_policy.min_discretionary_close_rr,
            kill_switch_active,
            risk_policy.force_exit_to_target,
        ) {
            rejected_orders.push(RejectedOrder {
                order: ord,
                code: "MICRO_PROFIT_CLOSE_BLOCKED".to_string(),
                reason,
            });
        } else {
            approved_orders.push(ord);
        }
    }

    // 6. P0-6 — Strict Local Dexter <= 1.0% Numerical Grounding Gate
    let packs_vec = ordered_ground_truth_packs(
        &temp_ctx.ground_truth,
        &decision.ground_truth_snapshot_id,
    );
    let dexter_gated = !approved_orders.is_empty();
    let dexter_report = if dexter_gated {
        let traded_syms: Vec<String> = approved_orders.iter().map(|o| o.symbol.clone()).collect();
        verify_execution_grounding(
            &decision.cited_metrics,
            &packs_vec,
            &traded_syms,
            &decision.run_analysis.reviewed_investments,
            now_utc,
        )
    } else {
        verify_grounding(&decision.cited_metrics, &packs_vec)
    };
    if !dexter_report.passed && !approved_orders.is_empty() {
        let detail = dexter_report
            .mismatches
            .first()
            .map(|m| m.reason.clone())
            .unwrap_or_else(|| {
                format!(
                    "numerical grounding error {:.4}% exceeded 1.0% threshold",
                    dexter_report.max_rel_error_pct
                )
            });
        tracing::warn!(
            max_rel_error_pct = dexter_report.max_rel_error_pct,
            mismatches = dexter_report.mismatches.len(),
            reason = %detail,
            "Dexter <= 1.0% grounding check failed; blocking order execution"
        );
        for ord in approved_orders.drain(..) {
            rejected_orders.push(RejectedOrder {
                order: ord,
                code: "DEXTER_GROUNDING_FAILED".to_string(),
                reason: detail.clone(),
            });
        }
    }

    // 7. Stage B — TradePermissionPolicy v2 + Rolling Velocity + CRIMS + Actionable Feedback
    let (market_regime, vix_level) = crate::permission::extract_market_regime_and_vix_with_cycle(
        &temp_ctx.quotes,
        &temp_ctx.desk_cards,
        temp_ctx.market_cycle.as_ref(),
    );

    // P0-2: velocity ledger / pending-approval faults fail closed when velocity is enforced.
    let mut ledger_io_error: Option<String> = None;
    let ledger_entries = match velocity_ledger.load_entries() {
        Ok(entries) => entries,
        Err(err) => {
            let msg = format!(
                "failed to load velocity ledger {}: {err}",
                velocity_ledger.path().display()
            );
            if rt.velocity_enforced {
                tracing::error!(error = %msg, "velocity ledger fault; RISK_INCREASING orders fail closed");
                ledger_io_error = Some(msg);
            } else {
                tracing::warn!(error = %msg, "velocity ledger unreadable (not enforced); treating as empty");
            }
            Vec::new()
        }
    };
    let (pending_sym, pending_tot) = match approval_queue.pending_notional_totals(
        &config.agent_id,
        config.execution_env,
        now_utc,
    ) {
        Ok(v) => v,
        Err(err) => {
            let msg = format!("failed to load pending approval totals: {err}");
            if rt.velocity_enforced {
                tracing::error!(error = %msg, "approval queue fault; RISK_INCREASING orders fail closed");
                ledger_io_error.get_or_insert(msg);
            } else {
                tracing::warn!(error = %msg, "approval queue unreadable (not enforced); treating as empty");
            }
            (BTreeMap::new(), FixedDecimal::ZERO)
        }
    };

    let sector_by_sym = build_sector_by_symbol(
        &pre_snapshot.positions,
        &temp_ctx.desk_cards,
        &temp_ctx.ground_truth,
        &temp_ctx.quotes,
    );
    let grounding_failures = if dexter_gated {
        rt.prior_grounding_failures
            .saturating_add(u32::from(!dexter_report.passed))
    } else {
        rt.prior_grounding_failures
    };
    let perm_ctx = PermissionInputContext {
        agent_id: &config.agent_id,
        execution_env: config.execution_env,
        snapshot: &pre_snapshot,
        sector_by_sym: &sector_by_sym,
        desk_cards: &temp_ctx.desk_cards,
        ground_truth: &temp_ctx.ground_truth,
        quotes: &temp_ctx.quotes,
        open_orders: &open_orders,
        pending_symbol_notional: &pending_sym,
        pending_total_notional: pending_tot,
        market_session,
        market_regime,
        vix_level,
        dexter_passed: dexter_report.passed,
        dexter_checked_count: dexter_report.checked_count,
        consecutive_losses: rt.consecutive_losses,
        consecutive_grounding_failures: grounding_failures,
        turbo_revoked,
        live_4lock_confirmed: rt.live_4lock_confirmed,
        template_sha256: Some(temp_ctx.template.content_sha256.clone()),
        now_utc,
    };

    // P1-3: batch-aware pro-forma book (nets foreign working orders + earlier batch orders).
    let mut book = ProFormaBook::new(&pre_snapshot.positions, &open_orders, Some(agent_prefix));

    let mut permission_allowed_orders = Vec::with_capacity(approved_orders.len());
    let mut pending_review_items: Vec<PendingReviewItem> = Vec::new();
    let mut permission_feedback: Vec<PermissionFeedback> = Vec::new();
    let mut permission_verdicts: Vec<PermissionVerdict> = Vec::new();
    let mut risk_effect_by_coid: BTreeMap<String, PermissionRiskEffect> = BTreeMap::new();
    let mut turbo_granted_coids: BTreeSet<String> = BTreeSet::new();

    // Track running intra-batch notional so multiple orders in one batch can't bypass velocity caps
    let mut batch_entries = ledger_entries;

    let eval_perm_for_order = |order: &OrderIntent,
                               exposure_notional: FixedDecimal,
                               side_kind: PermissionSide,
                               risk_effect: PermissionRiskEffect,
                               batch_entries: &[VelocityEntry]|
     -> (PermissionVerdict, crate::permission::RollingWindowSnapshot, Option<String>, Option<String>) {
        let (sector, industry) = extract_symbol_sector_industry(
            &order.symbol,
            &temp_ctx.desk_cards,
            &temp_ctx.ground_truth,
            &temp_ctx.quotes,
        );
        let raw_conviction = decision
            .run_analysis
            .reviewed_investments
            .iter()
            .find(|inv| symbols_equal(&inv.symbol, &order.symbol))
            .map(|inv| inv.conviction);
        let conviction = bounded_conviction(raw_conviction, &order.symbol, conviction_upper_bounds);
        let (perm_input, rolling_24h) = build_order_permission_input(
            &perm_ctx,
            batch_entries,
            order,
            exposure_notional,
            side_kind,
            risk_effect,
            sector.clone(),
            industry.clone(),
            conviction,
        );
        let verdict = evaluate_permission(config.permission_policy.as_ref(), &perm_input);
        (verdict, rolling_24h, sector, industry)
    };

    for order in approved_orders {
        let spot = spot_prices
            .get(&order.symbol)
            .copied()
            .or(order.limit_price)
            .unwrap_or(FixedDecimal::ZERO);
        let exposure_notional = compute_order_exposure_notional(&order, spot);
        let (side_kind, risk_effect) = book.classify(&order);

        if ledger_required_for_effect(
            config.permission_policy.as_ref(),
            config.execution_env,
            broker.is_live(),
            risk_effect,
        ) {
            if let Some(ref io_msg) = ledger_io_error {
                rejected_orders.push(RejectedOrder {
                    order,
                    code: "VELOCITY_LEDGER_IO_ERROR".to_string(),
                    reason: io_msg.clone(),
                });
                continue;
            }
        }

        let (verdict, _, sector, industry) =
            eval_perm_for_order(&order, exposure_notional, side_kind, risk_effect, &batch_entries);

        if let Some(ref fb) = verdict.feedback {
            permission_feedback.push(fb.clone());
        }
        permission_verdicts.push(verdict.clone());

        let batch_entry = VelocityEntry {
            timestamp_utc: now_utc.to_rfc3339(),
            agent_id: config.agent_id.clone(),
            execution_env: config.execution_env,
            symbol: order.symbol.clone(),
            notional_usd: exposure_notional,
            risk_effect,
            client_order_id: order.client_order_id.clone(),
        };
        match verdict.outcome {
            PermissionOutcome::Allow => {
                if risk_effect == PermissionRiskEffect::RiskIncreasing {
                    batch_entries.push(batch_entry);
                }
                if verdict
                    .matched_rule_ids
                    .iter()
                    .any(|r| r == "TURBO_FULL_GRANT" || r == "TURBO_LIMITED_GRANT")
                {
                    turbo_granted_coids.insert(order.client_order_id.clone());
                }
                risk_effect_by_coid.insert(order.client_order_id.clone(), risk_effect);
                book.commit(&order);
                permission_allowed_orders.push(order);
            }
            PermissionOutcome::Deny => {
                rejected_orders.push(RejectedOrder {
                    order,
                    code: "PERMISSION_DENIED".to_string(),
                    reason: verdict.explanation,
                });
            }
            PermissionOutcome::HumanReview => {
                // Queued reviews consume inventory and velocity budget for LATER orders in the
                // same batch (conservative: they may be approved).
                if risk_effect == PermissionRiskEffect::RiskIncreasing {
                    batch_entries.push(batch_entry);
                }
                book.commit(&order);
                pending_review_items.push(PendingReviewItem {
                    order,
                    observed_spot: spot,
                    exposure_notional,
                    verdict,
                    sector,
                    industry,
                });
            }
        }
    }

    // For Stage A adaptable rejections (e.g., agent proposed `$4,000 MARKET` when Stage A bans MARKET
    // and Stage B allows `LIMIT <= $2,500`), also synthesize actionable PermissionFeedback UNLESS
    // Stage B would deny/block for a non-adaptable reason (blacklist, kill-switch, drawdown, etc.).
    if config.permission_policy.is_some() && !kill_switch_active {
        for rej in &rejected_orders {
            let stage_a_adaptable = matches!(
                rej.code.as_str(),
                "MARKET_ORDER_DISALLOWED"
                    | "STOP_MARKET_ORDER_DISALLOWED"
                    | "ORDER_TYPE_NOT_ALLOWED"
                    | "MAX_ORDER_NOTIONAL_EXCEEDED"
                    | "POSITION_CAP_EXCEEDED"
            );
            if !stage_a_adaptable {
                continue;
            }
            let spot = spot_prices
                .get(&rej.order.symbol)
                .copied()
                .or(rej.order.limit_price)
                .unwrap_or(FixedDecimal::ZERO);
            let exposure_notional = compute_order_exposure_notional(&rej.order, spot);
            let (side_kind, risk_effect) = book.classify(&rej.order);
            let (verdict, rolling_24h_rej, _, _) = eval_perm_for_order(
                &rej.order,
                exposure_notional,
                side_kind,
                risk_effect,
                &batch_entries,
            );
            if let Some(mut fb) = verdict.feedback {
                // Keep non-adaptable Stage B blocks (like INDUSTRY_RESTRICTED / SYMBOL_RESTRICTED) non-adaptable!
                if fb.can_adapt {
                    if !fb.human_message.contains(&rej.reason) {
                        fb.human_message = format!("{} (Stage A: {})", fb.human_message, rej.reason);
                    }
                    permission_feedback.push(fb);
                }
            } else if verdict.outcome == PermissionOutcome::Allow {
                // Stage B allowed it, only Stage A order-type/notional failed -> synthesize bounds feedback!
                let summary = build_permission_prompt_summary(
                    config.permission_policy.as_ref(),
                    config.execution_env,
                    pre_snapshot.equity_nav,
                    &rolling_24h_rej,
                    turbo_revoked,
                    now_utc,
                );
                let mut bounds = summary.allowed_bounds;
                if !risk_policy.allow_market_orders {
                    bounds
                        .allowed_order_types
                        .retain(|t| *t != crate::permission::PermissionOrderType::Market);
                }
                if !risk_policy.allow_stop_market_orders {
                    bounds
                        .allowed_order_types
                        .retain(|t| *t != crate::permission::PermissionOrderType::Stop);
                }
                if let Some(cap) = risk_policy.max_order_notional_usd {
                    bounds.max_notional_usd = Some(
                        bounds
                            .max_notional_usd
                            .map_or(cap, |prev| prev.min(cap)),
                    );
                }
                let allowed_ots: Vec<&str> = bounds
                    .allowed_order_types
                    .iter()
                    .map(|t| t.as_str())
                    .collect();
                let cap_str = bounds
                    .max_notional_usd
                    .map(|n| format!("${:.2}", n.to_f64()))
                    .unwrap_or_else(|| "policy limits".into());
                permission_feedback.push(PermissionFeedback {
                    symbol: rej.order.symbol.clone(),
                    decision: PermissionOutcome::Deny,
                    reason_code: if matches!(
                        rej.code.as_str(),
                        "MARKET_ORDER_DISALLOWED"
                            | "STOP_MARKET_ORDER_DISALLOWED"
                            | "ORDER_TYPE_NOT_ALLOWED"
                    ) {
                        "ORDER_TYPE_DISALLOWED".into()
                    } else {
                        "NOTIONAL_ABOVE_LIMIT".into()
                    },
                    human_message: format!(
                        "Only investments under {cap_str} are allowed for {} orders ({})",
                        allowed_ots.join("/"),
                        rej.reason
                    ),
                    allowed_bounds: bounds,
                    can_adapt: true,
                    determining_rule_ids: vec![rej.code.clone()],
                });
            }
        }
    }

    // 7c. Additive Broker-Layer Validation (runs AFTER non-bypassable Common Stage A / Dexter /
    //     Stage B enforcement so broker customization can tighten or validate wire constraints
    //     without ever weakening common-layer risk caps).
    let mut broker_validated_orders = Vec::with_capacity(permission_allowed_orders.len());
    for order in permission_allowed_orders {
        match broker.validate_order_for_broker(&order, &pre_snapshot) {
            Ok(()) => broker_validated_orders.push(order),
            Err(reason) => {
                tracing::warn!(
                    symbol = %order.symbol,
                    broker = %broker.name(),
                    reason = %reason,
                    "broker-layer order validation rejected order"
                );
                rejected_orders.push(RejectedOrder {
                    order,
                    code: "BROKER_VALIDATION_FAILED".to_string(),
                    reason,
                });
            }
        }
    }

    Ok(PipelineEvaluation {
        now_utc,
        market_clock: active_market_clock.clone(),
        open_orders,
        pre_snapshot,
        spot_prices,
        live_quotes,
        asset_specs,
        daily_stats,
        packs_vec,
        dexter_report,
        dexter_gated,
        approved_orders: broker_validated_orders,
        rejected_orders,
        pending_review_items,
        permission_feedback,
        permission_verdicts,
        risk_effect_by_coid,
        turbo_granted_coids,
    })
}

struct OpenOrderReconciliation {
    orders_to_submit: Vec<OrderIntent>,
    orders_cancelled: usize,
    orders_skipped_duplicate: usize,
    refreshed_open_orders: Option<Vec<OpenOrder>>,
}

fn within_rel_tolerance(actual: FixedDecimal, target: FixedDecimal, tol_str: &str) -> bool {
    if !actual.is_positive() || !target.is_positive() {
        return false;
    }
    let tol = FixedDecimal::from_str_exact(tol_str).unwrap_or(FixedDecimal::ZERO);
    let Ok(diff) = actual.checked_sub(target).and_then(FixedDecimal::abs) else {
        return false;
    };
    let Ok(rel) = FixedDecimal::pct_ratio(diff, target) else {
        return false;
    };
    rel <= tol
}

fn optional_price_matches(
    open_px: Option<FixedDecimal>,
    intent_px: Option<FixedDecimal>,
    tol_str: &str,
) -> bool {
    match (open_px, intent_px) {
        (None, None) => true,
        (Some(op), Some(ip)) => within_rel_tolerance(op, ip, tol_str),
        _ => false,
    }
}

fn is_matching_resting_order(open: &OpenOrder, intent: &OrderIntent) -> bool {
    symbols_equal(&open.symbol, &intent.symbol)
        && open.side == intent.side
        && open.order_type == intent.order_type
        && within_rel_tolerance(open.remaining_quantity, intent.quantity, "0.01")
        && optional_price_matches(open.limit_price, intent.limit_price, "0.001")
        && optional_price_matches(open.stop_price, intent.stop_price, "0.001")
}

mod order_context;
pub(crate) mod submission_recovery;
#[cfg(test)]
mod recovery_tests;
#[cfg(all(test, feature = "live-harness-e2e"))]
mod maintenance_tests;
pub(crate) use order_context::decision_input;

fn is_foreign_order_conflict(
    foreign: &OpenOrder,
    intent: &OrderIntent,
    policy: &RiskPolicy,
    snapshot: &AccountSnapshot,
    spot_prices: &BTreeMap<String, FixedDecimal>,
) -> bool {
    if !symbols_equal(&foreign.symbol, &intent.symbol) {
        return false;
    }
    // 1. Any opposite-side order, any sell order (held_for_orders), or any protective stop / bracket / OCO / OTO
    if order_context::blocks_side(foreign, intent.side) { return true; }
    // 2. Same-side BUY foreign order: check if combined exposure breaches max_single_position_pct
    if snapshot.equity_nav.is_positive() {
        let spot = spot_prices
            .get(&intent.symbol)
            .copied()
            .or(intent.limit_price)
            .unwrap_or(FixedDecimal::ZERO);
        let foreign_px = foreign.limit_price.unwrap_or(spot);
        let foreign_notional = foreign.notional.unwrap_or_else(|| {
            foreign
                .remaining_quantity
                .checked_mul(foreign_px)
                .and_then(|v| v.checked_mul(foreign.asset_type.contract_multiplier()))
                .unwrap_or(FixedDecimal::ZERO)
        });
        let intent_notional = compute_order_exposure_notional(intent, spot);
        let existing_mv = snapshot
            .positions
            .iter()
            .filter(|p| symbols_equal(&p.symbol, &intent.symbol))
            .fold(FixedDecimal::ZERO, |acc, p| {
                acc.checked_add(p.market_value.abs().unwrap_or(FixedDecimal::ZERO))
                    .unwrap_or(acc)
            });
        let max_pos = snapshot
            .equity_nav
            .checked_mul(policy.max_single_position_pct)
            .unwrap_or(FixedDecimal::ZERO);
        let combined = existing_mv
            .checked_add(foreign_notional)
            .and_then(|v| v.checked_add(intent_notional))
            .unwrap_or(FixedDecimal::from_i64(i64::MAX / 4).unwrap());
        if combined > max_pos {
            return true;
        }
    }
    false
}

/// Returns `true` when a resting order is in an in-flight (unsettled) or terminal state where
/// issuing `replace_order` or destructive `cancel_order` is unsafe or invalid.
pub fn is_non_replaceable_order_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "pending_replace"
            | "pending_cancel"
            | "pending_new"
            | "held"
            | "accepted_for_bidding"
            | "replaced"
            | "filled"
            | "canceled"
            | "cancelled"
            | "expired"
            | "rejected"
            | "suspended"
            | "done_for_day"
            | "stopped"
            | "calculated"
    )
}

/// Returns `true` when `replace_order` failed because an earlier replacement or cancellation on
/// the broker order chain has not settled yet (e.g. Alpaca `42210000` `"order chain not fully replaced"`).
/// In these cases, falling back to `cancel_order` is unsafe and the existing resting exit must be preserved.
pub fn is_order_chain_replace_conflict(err: &BrokerError) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("order chain not fully replaced")
        || msg.contains("pending_replace")
        || msg.contains("pending replace")
        || msg.contains("pending_cancel")
        || msg.contains("pending cancel")
        || msg.contains("already being replaced")
        || msg.contains("cannot be replaced while")
}

fn is_compound_exit_order_class(order_class: Option<&str>) -> bool {
    order_class
        .map(str::trim)
        .is_some_and(|c| c.eq_ignore_ascii_case("oco") || c.eq_ignore_ascii_case("bracket"))
}

/// Returns a sibling or parent order in `open_orders` that is currently in-flight
/// (`pending_replace` / `pending_cancel`) on the same symbol and side and shares the same order
/// leg type or belongs to an OCO/bracket chain, so `replace_order` is deferred upfront without
/// provoking `42210000 "order chain not fully replaced"` or issuing destructive cancellations.
pub fn find_inflight_chain_blocker<'a>(
    existing: &OpenOrder,
    open_orders: &'a [OpenOrder],
) -> Option<&'a OpenOrder> {
    let existing_ref = existing.broker_order_ref.trim();
    if existing_ref.is_empty() {
        return None;
    }
    let existing_compound = is_compound_exit_order_class(existing.order_class.as_deref());
    let existing_group = crate::risk::oco_group_id(existing);
    open_orders.iter().find(|other| {
        let other_ref = other.broker_order_ref.trim();
        if other_ref.is_empty()
            || other_ref == existing_ref
            || other.side != existing.side
            || !symbols_equal(&other.symbol, &existing.symbol)
        {
            return false;
        }
        let is_inflight = matches!(
            other.status.trim().to_ascii_lowercase().as_str(),
            "pending_replace" | "pending_cancel"
        );
        if !is_inflight {
            return false;
        }
        let other_group = crate::risk::oco_group_id(other);
        let same_leg_type = other.order_type == existing.order_type;
        let chain_linked = existing_compound
            || is_compound_exit_order_class(other.order_class.as_deref())
            || existing_group.is_some_and(|g| g == other_ref)
            || other_group
                .is_some_and(|g| g == existing_ref || existing_group.is_some_and(|eg| eg == g));
        same_leg_type || chain_linked
    })
}

/// Returns `true` when cancelling `existing` during extended hours (`PreMarket` / `AfterHours`)
/// would strip compound exit protection (because the broker cancels sibling OCO/bracket legs or
/// the resting exit pairs with an active `Stop`/`StopLimit` leg while extended-hours fallback only
/// submits a `Simple` `day` limit order).
pub fn is_extended_hours_protected_compound_exit(
    existing: &OpenOrder,
    open_orders: &[OpenOrder],
    runtime_state: &AgentRuntimeState,
) -> bool {
    if is_compound_exit_order_class(existing.order_class.as_deref()) {
        return true;
    }
    let existing_ref = existing.broker_order_ref.trim();
    let has_sibling_stop_open = open_orders.iter().any(|other| {
        let other_ref = other.broker_order_ref.trim();
        (existing_ref.is_empty() || other_ref != existing_ref)
            && other.side == existing.side
            && symbols_equal(&other.symbol, &existing.symbol)
            && !is_terminal_open_order_status(&other.status)
            && matches!(
                other.order_type,
                crate::risk::OrderType::Stop | crate::risk::OrderType::StopLimit
            )
    });
    if has_sibling_stop_open {
        return true;
    }
    runtime_state.pending_exit_plans.values().any(|plan| {
        symbols_equal(&plan.symbol, &existing.symbol)
            && !plan.status.is_terminal()
            && plan.exit_order_ids.iter().any(|id| {
                let clean = id.trim();
                !clean.is_empty() && (existing_ref.is_empty() || clean != existing_ref)
            })
    })
}

fn remove_cancelled_exit_order_id(
    runtime_state: &mut AgentRuntimeState,
    sym: &str,
    cancelled_order_id: &str,
) {
    let now_iso = Utc::now().to_rfc3339();
    for plan in runtime_state.pending_exit_plans.values_mut() {
        if symbols_equal(&plan.symbol, sym) && !plan.status.is_terminal() {
            let before = plan.exit_order_ids.len();
            plan.exit_order_ids
                .retain(|id| id.as_str() != cancelled_order_id);
            if plan.exit_order_ids.len() != before {
                plan.updated_at_utc = now_iso.clone();
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_order_adjustments(
    config: &AgentConfig,
    broker: &dyn Broker,
    broker_caps: &crate::broker::BrokerCapabilities,
    allow_extended_hours: bool,
    pre_snapshot: &AccountSnapshot,
    open_orders: &[OpenOrder],
    managed_set: Option<&BTreeSet<String>>,
    closing_symbols_in_batch: &BTreeSet<String>,
    market_session: Option<&MarketSessionContext>,
    run_id: &str,
    adjustments: &[OrderAdjustment],
    runtime_state: &mut AgentRuntimeState,
) -> usize {
    execute_order_adjustments_with_policy(
        config,
        broker,
        broker_caps,
        allow_extended_hours,
        FixedDecimal::from_str_exact("0.50").unwrap(),
        pre_snapshot,
        open_orders,
        managed_set,
        closing_symbols_in_batch,
        market_session,
        run_id,
        adjustments,
        runtime_state,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_order_adjustments_with_policy(
    config: &AgentConfig,
    broker: &dyn Broker,
    broker_caps: &crate::broker::BrokerCapabilities,
    allow_extended_hours: bool,
    min_reward_risk_ratio: FixedDecimal,
    pre_snapshot: &AccountSnapshot,
    open_orders: &[OpenOrder],
    managed_set: Option<&BTreeSet<String>>,
    closing_symbols_in_batch: &BTreeSet<String>,
    market_session: Option<&MarketSessionContext>,
    run_id: &str,
    adjustments: &[OrderAdjustment],
    runtime_state: &mut AgentRuntimeState,
) -> usize {
    if is_kill_switch_active(config) && !config.kill_switch_allow_risk_reducing {
        tracing::warn!("kill switch active; skipping AI order_adjustments");
        return 0;
    }
    let is_extended_hours = market_session.is_some_and(|ms| ms.is_extended_hours);
    let market_closed = market_session
        .is_some_and(|ms| matches!(ms.session, MarketSession::MaintenanceBreak | MarketSession::Closed));
    let agent_prefix = agent_order_id_prefix(&config.agent_id);
    let (tracked_exit_order_ids, tracked_entry_order_ids) = order_context::tracked(runtime_state);
    let adjustment_store = RuntimeStateStore::from_config(config);
    let is_agent_owned = order_context::ownership(
        open_orders,
        &agent_prefix,
        &tracked_exit_order_ids,
        &tracked_entry_order_ids,
    );
    let mut adjusted_count = 0usize;

    for adj in adjustments {
        let sym = canonicalize_symbol(&adj.symbol);
        if sym.is_empty() {
            continue;
        }
        if closing_symbols_in_batch.contains(&sym) {
            tracing::info!(
                symbol = %sym,
                "skipping order_adjustment because an approved closing order for this symbol is already queued in this cycle"
            );
            continue;
        }
        if let Some(allowed) = managed_set {
            let root = crate::risk::symbol_underlying_root(&sym);
            if !allowed.contains(&sym) && !allowed.contains(&root) {
                tracing::warn!(symbol = %sym, "skipping order_adjustment outside managed_symbols_allowlist");
                continue;
            }
        }
        let Some(pos) = pre_snapshot
            .positions
            .iter()
            .find(|p| symbols_equal(&p.symbol, &sym) && !p.quantity.is_zero())
        else {
            tracing::warn!(symbol = %sym, "skipping order_adjustment: no live position held");
            continue;
        };
        let is_short = pos.quantity.is_negative();
        let abs_pos_qty = pos.quantity.abs().unwrap_or(FixedDecimal::ZERO);
        let expected_close_side = if is_short {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let entry_side = if is_short {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };

        // Validate positive prices & tick alignment deterministically.
        let price_valid = |px: FixedDecimal| -> bool {
            if !px.is_positive() {
                return false;
            }
            let tick = required_price_tick(pos.asset_type, &sym, px);
            tick.scaled_nanos() <= 0 || px.scaled_nanos() % tick.scaled_nanos() == 0
        };
        if adj.new_limit_price.is_some_and(|p| !price_valid(p))
            || adj.new_stop_price.is_some_and(|p| !price_valid(p))
            || adj.new_stop_limit_price.is_some_and(|p| !price_valid(p))
        {
            tracing::warn!(symbol = %sym, "skipping order_adjustment with non-positive or off-tick price");
            continue;
        }
        if let (Some(sp), Some(slp)) = (adj.new_stop_price, adj.new_stop_limit_price) {
            if (!is_short && slp > sp) || (is_short && slp < sp) {
                tracing::warn!(symbol = %sym, "skipping order_adjustment: stop_limit_price conflicts with stop_price direction");
                continue;
            }
        }
        if let Some(qty) = adj.new_quantity {
            if !qty.is_positive() || qty > abs_pos_qty {
                tracing::warn!(
                    symbol = %sym,
                    new_qty = %qty,
                    live_qty = %pos.quantity,
                    "skipping order_adjustment: new_quantity exceeds live position"
                );
                continue;
            }
        }

        match adj.order_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(oid) => {
                let Some(existing) = open_orders
                    .iter()
                    .find(|o| o.broker_order_ref == oid && symbols_equal(&o.symbol, &sym))
                else {
                    tracing::warn!(symbol = %sym, order_id = %oid, "skipping order_adjustment: resting order not found");
                    continue;
                };
                let Ok(plan_key) = order_context::adjustment_plan(existing, runtime_state, &agent_prefix) else {
                    tracing::warn!(symbol = %sym, order_id = %oid, "skipping ambiguous or inconsistent exit adjustment");
                    continue;
                };
                if !is_agent_owned(existing) && plan_key.is_none() {
                    tracing::warn!(
                        symbol = %sym,
                        order_id = %oid,
                        client_order_id = %existing.client_order_id,
                        "skipping order_adjustment: resting order is foreign/manual"
                    );
                    continue;
                }
                if existing.side != expected_close_side {
                    tracing::warn!(symbol = %sym, order_id = %oid, "skipping order_adjustment on non-closing side");
                    continue;
                }
                if let Err(reason) = validate_order_adjustment_risk_bounds(
                    &sym,
                    pos,
                    adj,
                    Some(existing),
                    open_orders,
                    runtime_state,
                    min_reward_risk_ratio,
                ) {
                    tracing::warn!(symbol = %sym, order_id = %oid, reason, "skipping unsafe order_adjustment");
                    continue;
                }
                if is_non_replaceable_order_status(&existing.status) {
                    tracing::warn!(
                        symbol = %sym,
                        order_id = %oid,
                        status = %existing.status,
                        "deferring order_adjustment: resting exit order is in non-replaceable or in-flight status; preserving resting exit"
                    );
                    continue;
                }
                if let Some(blocker) = find_inflight_chain_blocker(existing, open_orders) {
                    tracing::warn!(
                        symbol = %sym,
                        order_id = %oid,
                        blocker_order_id = %blocker.broker_order_ref,
                        blocker_status = %blocker.status,
                        protection_at_risk = false,
                        "deferring order_adjustment: sibling/parent order on symbol is in-flight ({}); preserving resting exit without replace or cancel",
                        blocker.status
                    );
                    continue;
                }
                let replace_req = crate::cycle_guards::build_replace_order_request(
                    existing,
                    adj.new_quantity,
                    adj.new_limit_price,
                    adj.new_stop_price,
                    adj.new_stop_limit_price,
                );
                if crate::cycle_guards::replace_request_is_empty(&replace_req) {
                    tracing::info!(
                        symbol = %sym,
                        order_id = %oid,
                        "skipping no-op order_adjustment: all replace fields are empty after unchanged advanced-order qty omission"
                    );
                    continue;
                }
                match broker.replace_order(oid, &replace_req).await {
                    Ok(replaced) => {
                        if !submission_recovery::track_patch(
                            &adjustment_store, runtime_state, existing, &replaced,
                            replace_req.quantity.unwrap_or(existing.quantity),
                            plan_key.as_deref().map(|key| (key, agent_prefix.as_str())),
                        ) {
                            tracing::error!(symbol = %sym, order_id = %oid, "unconfirmed replacement or journal mismatch");
                            continue;
                        }
                        adjusted_count += 1;
                        let now_iso = Utc::now().to_rfc3339();
                        if let Some(key) = plan_key.as_ref() {
                            if let Some(plan) = runtime_state.pending_exit_plans.get_mut(key) {
                                if let Some(slot) =
                                    plan.exit_order_ids.iter_mut().find(|id| id.as_str() == oid)
                                {
                                    *slot = replaced.broker_order_ref.clone();
                                } else if !replaced.broker_order_ref.is_empty()
                                    && !plan.exit_order_ids.contains(&replaced.broker_order_ref)
                                {
                                    plan.exit_order_ids.push(replaced.broker_order_ref.clone());
                                }
                                if matches!(
                                    existing.order_type,
                                    crate::risk::OrderType::Stop
                                        | crate::risk::OrderType::StopLimit
                                ) {
                                    if let Some(sp) = adj.new_stop_price {
                                        plan.stop_loss_price = Some(sp);
                                    }
                                    if let Some(slp) =
                                        adj.new_stop_limit_price.or(adj.new_limit_price)
                                    {
                                        plan.stop_loss_limit_price = Some(slp);
                                    }
                                } else {
                                    if let Some(lp) = adj.new_limit_price {
                                        plan.take_profit_price = Some(lp);
                                    }
                                    if let Some(sp) = adj.new_stop_price {
                                        plan.stop_loss_price = Some(sp);
                                    }
                                    if let Some(slp) = adj.new_stop_limit_price {
                                        plan.stop_loss_limit_price = Some(slp);
                                    }
                                }
                                plan.updated_at_utc = now_iso.clone();
                            }
                        }
                        tracing::info!(
                            symbol = %sym,
                            old_order_id = %oid,
                            new_order_id = %replaced.broker_order_ref,
                            new_limit = ?adj.new_limit_price,
                            new_stop = ?adj.new_stop_price,
                            "AI order_adjustment replaced resting exit order cleanly"
                        );
                    }
                    Err(err) => {
                        if is_order_chain_replace_conflict(&err) {
                            tracing::warn!(
                                symbol = %sym,
                                order_id = %oid,
                                status = %existing.status,
                                error = %err,
                                protection_at_risk = false,
                                "replace_order rejected due to in-flight order chain / pending replace; preserving existing resting exit order without canceling"
                            );
                            continue;
                        }
                        let (preview_tp, preview_sl, preview_sl_limit) = if matches!(
                            existing.order_type,
                            crate::risk::OrderType::Stop | crate::risk::OrderType::StopLimit
                        ) {
                            (
                                None,
                                adj.new_stop_price.or(existing.stop_price),
                                adj.new_stop_limit_price
                                    .or(adj.new_limit_price)
                                    .or(existing.limit_price),
                            )
                        } else {
                            (
                                adj.new_limit_price.or(existing.limit_price),
                                adj.new_stop_price.or(existing.stop_price),
                                adj.new_stop_limit_price,
                            )
                        };
                        let is_overnight = market_session
                            .is_some_and(|ms| ms.session == MarketSession::Overnight);
                        let ext_compound_exit = is_extended_hours
                            && is_extended_hours_protected_compound_exit(
                                existing,
                                open_orders,
                                runtime_state,
                            );
                        let regular_compound_drops_sl = (is_compound_exit_order_class(
                            existing.order_class.as_deref(),
                        ) || crate::risk::oco_group_id(existing).is_some())
                            && (preview_sl.is_none() || preview_tp.is_none());
                        let preview_qty = adj
                            .new_quantity
                            .unwrap_or(existing.remaining_quantity)
                            .min(abs_pos_qty);
                        if market_closed
                            || is_overnight
                            || ext_compound_exit
                            || regular_compound_drops_sl
                            || (is_extended_hours
                                && (!allow_extended_hours
                                    || preview_tp.is_none()
                                    || pos.asset_type == AssetType::Option
                                    || !preview_qty.is_whole_integer()
                                    || !broker_caps.supports_extended_hours))
                        {
                            tracing::warn!(
                                symbol = %sym,
                                order_id = %oid,
                                order_class = ?existing.order_class,
                                error = %err,
                                market_closed,
                                is_overnight,
                                ext_compound_exit,
                                regular_compound_drops_sl,
                                allow_extended_hours,
                                protection_at_risk = false,
                                "replace_order failed during closed, overnight, compound-exit protection, or ineligible extended hours; preserving existing resting exit order instead of canceling"
                            );
                            continue;
                        }
                        // Check replacement eligibility and reserve before touching the resting exit.
                        let build_replacement = |qty| build_exit_order_intent_for_side(
                            &sym, pos.asset_type, entry_side, qty, preview_tp, preview_sl,
                            preview_sl_limit, broker_caps, is_extended_hours,
                            deterministic_exit_client_order_id(
                                "ai-adj", &format!("{run_id}-{oid}"), broker_caps.max_client_order_id_len,
                            ),
                            if adj.rationale.is_empty() {
                                format!("AI exit target adjustment for {sym}")
                            } else {
                                adj.rationale.clone()
                            },
                        );
                        let Ok(preview) = build_replacement(preview_qty) else { continue };
                        let reservation = match submission_recovery::reserve_adjustment(
                            config, &adjustment_store, runtime_state, broker, open_orders,
                            pre_snapshot, pos, &preview,
                        ).await {
                            Ok(reservation) => reservation,
                            Err(reason) => {
                                tracing::warn!(symbol = %sym, reason, "preserving resting exit");
                                continue;
                            }
                        };
                        if let Err(cancel_err) = broker.cancel_order(oid).await {
                            tracing::warn!(
                                symbol = %sym,
                                order_id = %oid,
                                error = %cancel_err,
                                protection_at_risk = false,
                                "cancel_order failed during cancel+replace fallback; existing resting exit order preserved"
                            );
                            continue;
                        }
                        // Poll until a verified non-fill, non-replace cancellation terminal status
                        // (fail closed on error, fill, replacement, or non-terminal timeout)
                        // so we NEVER double-sell if the resting exit filled or replaced during cancel!
                        let mut cancel_settled_safely = false;
                        let mut abort_logged = false;
                        let mut last_status: Option<String> = None;
                        for attempt in 0..10u32 {
                            match broker.get_order_status(oid).await {
                                Ok(st) => {
                                    last_status = Some(st.status.clone());
                                    if st.status.trim().eq_ignore_ascii_case("filled")
                                        || st.filled_quantity > existing.filled_quantity
                                    {
                                        tracing::warn!(
                                            symbol = %sym,
                                            order_id = %oid,
                                            status = %st.status,
                                            filled_qty = %st.filled_quantity,
                                            prior_filled_qty = %existing.filled_quantity,
                                            protection_at_risk = false,
                                            "resting exit filled during cancel+replace fallback; aborting replacement to prevent double-sell"
                                        );
                                        abort_logged = true;
                                        cancel_settled_safely = false;
                                        break;
                                    }
                                    if st.status.trim().eq_ignore_ascii_case("replaced") {
                                        tracing::warn!(
                                            symbol = %sym,
                                            order_id = %oid,
                                            status = %st.status,
                                            protection_at_risk = false,
                                            "resting exit transitioned to replaced during cancel+replace fallback; aborting replacement to prevent double-sell"
                                        );
                                        abort_logged = true;
                                        cancel_settled_safely = false;
                                        break;
                                    }
                                    if st.is_terminal() {
                                        cancel_settled_safely =
                                            submission_recovery::confirmed_cancellation(existing, &st);
                                        break;
                                    }
                                }
                                Err(poll_err) => {
                                    tracing::warn!(
                                        symbol = %sym,
                                        order_id = %oid,
                                        attempt = attempt + 1,
                                        error = %poll_err,
                                        protection_at_risk = true,
                                        "get_order_status failed during cancel+replace fallback; aborting replacement to prevent double-sell — next cycle exit reconciliation will verify protection"
                                    );
                                    abort_logged = true;
                                    cancel_settled_safely = false;
                                    break;
                                }
                            }
                            if attempt < 9 {
                                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            }
                        }
                        if !cancel_settled_safely {
                            if !abort_logged {
                                tracing::error!(
                                    symbol = %sym,
                                    order_id = %oid,
                                    last_status = %last_status.as_deref().unwrap_or("unknown"),
                                    attempts = 10u32,
                                    protection_at_risk = true,
                                    "cancel+replace fallback timed out waiting for terminal status after cancel_order; aborting replacement to prevent double-sell — next cycle exit reconciliation will verify protection"
                                );
                            }
                            continue;
                        }
                        let fresh_snap = match broker.get_account_snapshot().await {
                            Ok(snap) => snap,
                            Err(snap_err) => {
                                remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                                tracing::error!(
                                    symbol = %sym,
                                    cancelled_order_id = %oid,
                                    error = %snap_err,
                                    protection_at_risk = true,
                                    "get_account_snapshot failed after cancelling resting exit order in cancel+replace fallback; skipping replacement to prevent oversell — position may be unprotected until next cycle exit reconciliation"
                                );
                                continue;
                            }
                        };
                        let fresh_qty = fresh_snap
                            .positions
                            .into_iter()
                            .find(|p| {
                                symbols_equal(&p.symbol, &sym)
                                    && if is_short {
                                        p.quantity.is_negative()
                                    } else {
                                        p.quantity.is_positive()
                                    }
                            })
                            .and_then(|p| p.quantity.abs().ok())
                            .unwrap_or(FixedDecimal::ZERO);
                        if !fresh_qty.is_positive() {
                            remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                            tracing::info!(
                                symbol = %sym,
                                cancelled_order_id = %oid,
                                "position already flat after cancelling resting exit order; skipping replacement"
                            );
                            continue;
                        }
                        let target_qty = adj
                            .new_quantity
                            .unwrap_or(existing.remaining_quantity)
                            .min(fresh_qty);
                        let intent = match build_replacement(target_qty) {
                            Ok(intent) => intent,
                            Err(intent_err) => {
                                remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                                tracing::error!(
                                    symbol = %sym,
                                    cancelled_order_id = %oid,
                                    target_qty = %target_qty,
                                    error = %intent_err,
                                    protection_at_risk = true,
                                    "build_exit_order_intent failed after cancelling resting exit order in cancel+replace fallback; position is unprotected until next cycle exit reconciliation"
                                );
                                continue;
                            }
                        };
                        if let Err(reason) = crate::cedar_guard::authorize_broker_order(
                            config,
                            &intent,
                            Some(pos.mark_price),
                            is_kill_switch_active(config),
                            true,
                            true,
                        ) {
                            remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                            tracing::error!(
                                symbol = %sym,
                                cancelled_order_id = %oid,
                                reason = %reason,
                                protection_at_risk = true,
                                "Cedar guard denied replacement exit order after cancel+replace fallback; skipping submit"
                            );
                            continue;
                        }
                        match reservation.submit(broker, &intent, pos.mark_price).await {
                            Ok(OrderSubmission::Pending {
                                broker_order_ref,
                                status,
                                ..
                            }) => {
                                adjusted_count += 1;
                                let now_iso = Utc::now().to_rfc3339();
                                if let Some(key) = plan_key.as_ref() {
                                    if let Some(plan) = runtime_state.pending_exit_plans.get_mut(key) {
                                        if let Some(slot) = plan
                                            .exit_order_ids
                                            .iter_mut()
                                            .find(|id| id.as_str() == oid)
                                        {
                                            *slot = broker_order_ref.clone();
                                        } else if !broker_order_ref.is_empty()
                                            && !plan.exit_order_ids.contains(&broker_order_ref)
                                        {
                                            plan.exit_order_ids.push(broker_order_ref.clone());
                                        }
                                        if intent.take_profit_price.is_some() {
                                            plan.take_profit_price = intent.take_profit_price;
                                        }
                                        if intent.stop_loss_price.is_some() {
                                            plan.stop_loss_price = intent.stop_loss_price;
                                        }
                                        if intent.stop_loss_limit_price.is_some() {
                                            plan.stop_loss_limit_price =
                                                intent.stop_loss_limit_price;
                                        }
                                        plan.updated_at_utc = now_iso.clone();
                                    }
                                }
                                tracing::info!(
                                    symbol = %sym,
                                    old_order_id = %oid,
                                    new_order_id = %broker_order_ref,
                                    status = %status,
                                    target_qty = %target_qty,
                                    "AI order_adjustment completed verified cancel+replace fallback cleanly"
                                );
                            }
                            Ok(OrderSubmission::Filled(fill)) => {
                                adjusted_count += 1;
                                remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                                tracing::info!(
                                    symbol = %sym,
                                    old_order_id = %oid,
                                    new_order_id = %fill.broker_order_ref,
                                    fill_qty = %fill.quantity,
                                    fill_price = %fill.fill_price,
                                    "AI order_adjustment cancel+replace replacement filled immediately"
                                );
                            }
                            Err(submit_err) => {
                                remove_cancelled_exit_order_id(runtime_state, &sym, oid);
                                tracing::error!(
                                    symbol = %sym,
                                    cancelled_order_id = %oid,
                                    target_qty = %target_qty,
                                    error = %submit_err,
                                    protection_at_risk = true,
                                    "submit_order failed after cancelling resting exit order in cancel+replace fallback; position is unprotected until next cycle exit reconciliation"
                                );
                            }
                        }
                    }
                }
            }
            None => {
                // Attach a fresh resting exit order to an UNPROTECTED_HOLDING chosen by AI!
                if let Err(reason) = validate_order_adjustment_risk_bounds(
                    &sym,
                    pos,
                    adj,
                    None,
                    open_orders,
                    runtime_state,
                    min_reward_risk_ratio,
                ) {
                    tracing::warn!(symbol = %sym, reason, "skipping unsafe attach_exit order_adjustment");
                    continue;
                }
                let covered = crate::exit_manager::covered_exit_qty_deduped(
                    open_orders,
                    &sym,
                    expected_close_side,
                );
                let uncovered = abs_pos_qty
                    .checked_sub(covered)
                    .unwrap_or(FixedDecimal::ZERO);
                if !uncovered.is_positive() {
                    continue;
                }
                let target_qty = adj.new_quantity.map(|q| q.min(uncovered)).unwrap_or(uncovered);
                let cid = deterministic_exit_client_order_id(
                    "ai-attach",
                    &format!("{run_id}-{sym}"),
                    broker_caps.max_client_order_id_len,
                );
                let rationale = if adj.rationale.is_empty() {
                    format!("AI-chosen resting exit target for unprotected holding {sym}")
                } else {
                    adj.rationale.clone()
                };
                if let Ok(intent) = build_exit_order_intent_for_side(
                    &sym,
                    pos.asset_type,
                    entry_side,
                    target_qty,
                    adj.new_limit_price,
                    adj.new_stop_price,
                    adj.new_stop_limit_price,
                    broker_caps,
                    is_extended_hours,
                    cid.clone(),
                    rationale,
                ) {
                    let overnight_blocked = market_session
                        .is_some_and(|ms| ms.session == MarketSession::Overnight)
                        && market_session.is_some_and(|ms| {
                            ms.overnight_tradable_by_symbol.get(&sym) == Some(&false)
                        });
                    if crate::exit_oco_upgrade::should_defer_exit_for_session(
                        &intent,
                        market_closed,
                        is_extended_hours,
                        allow_extended_hours,
                        overnight_blocked,
                    ) {
                        tracing::warn!(
                            symbol = %sym,
                            order_type = ?intent.order_type,
                            extended_hours = intent.extended_hours,
                            market_closed,
                            allow_extended_hours,
                            "deferring attach_exit until RTH: exit order is not eligible during current session"
                        );
                        continue;
                    }
                    let reservation = match submission_recovery::reserve_adjustment(
                        config, &adjustment_store, runtime_state, broker, open_orders,
                        pre_snapshot, pos, &intent,
                    ).await {
                        Ok(reservation) => reservation,
                        Err(reason) => {
                            tracing::warn!(symbol = %sym, reason, "skipping unsafe attach_exit");
                            continue;
                        }
                    };
                    match reservation.submit(broker, &intent, pos.mark_price).await {
                        Ok(OrderSubmission::Pending {
                            broker_order_ref, ..
                        }) => {
                            adjusted_count += 1;
                            let now_iso = Utc::now().to_rfc3339();
                            runtime_state.record_pending_exit_plan(PendingExitPlan {
                                entry_order_id: format!("ai-attach-{sym}-{run_id}"),
                                client_order_id: cid,
                                symbol: sym.clone(),
                                asset_type: pos.asset_type,
                                side: entry_side,
                                qty: target_qty,
                                entry_price: Some(pos.avg_cost),
                                take_profit_price: intent.take_profit_price,
                                stop_loss_price: intent.stop_loss_price,
                                stop_loss_limit_price: intent.stop_loss_limit_price,
                                bracket_attached_natively: false,
                                exit_order_ids: vec![broker_order_ref.clone()],
                                status: PendingExitPlanStatus::ExitOrderPlaced,
                                created_at_utc: now_iso.clone(),
                                updated_at_utc: now_iso,
                            });
                            tracing::info!(
                                symbol = %sym,
                                exit_order_id = %broker_order_ref,
                                qty = %target_qty,
                                "AI attached resting exit order to unprotected holding"
                            );
                        }
                        Ok(OrderSubmission::Filled(_)) => {
                            adjusted_count += 1;
                        }
                        Err(err) => {
                            tracing::warn!(
                                symbol = %sym,
                                error = %err,
                                "failed attaching AI resting exit to unprotected holding"
                            );
                        }
                    }
                }
            }
        }
    }

    adjusted_count
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_open_orders(
    broker: &dyn Broker,
    risk_policy: &RiskPolicy,
    pre_snapshot: &mut AccountSnapshot,
    funding_ledger: &crate::state::FundingPerformanceLedger,
    cumulative_realized_pnl: FixedDecimal,
    spot_prices: &BTreeMap<String, FixedDecimal>,
    open_orders: &[OpenOrder],
    agent_order_prefix: &str,
    tracked_exit_order_ids: &HashSet<String>,
    tracked_entry_order_ids: &HashSet<String>,
    approved_orders: Vec<OrderIntent>,
    rejected_orders: &mut Vec<RejectedOrder>,
    base_risk_ctx: &RiskEvalContext<'_>,
    mandate: Option<crate::mandate::Mandate>,
    dry_run: bool,
    now_override: Option<DateTime<Utc>>,
) -> Result<OpenOrderReconciliation, EngineError> {
    if open_orders.is_empty() || approved_orders.is_empty() {
        return Ok(OpenOrderReconciliation {
            orders_to_submit: approved_orders,
            orders_cancelled: 0,
            orders_skipped_duplicate: 0,
            refreshed_open_orders: None,
        });
    }

    let is_closed_or_ext = crate::risk::resolve_active_market_session(base_risk_ctx)
        .is_some_and(|ms| ms.is_closed_or_break() || ms.is_extended_hours());
    let mut pos_qty_by_sym: BTreeMap<String, FixedDecimal> = BTreeMap::new();
    for p in &pre_snapshot.positions {
        let sym = canonicalize_symbol(&p.symbol);
        if !sym.is_empty() {
            let entry = pos_qty_by_sym.entry(sym).or_insert(FixedDecimal::ZERO);
            *entry = entry.checked_add(p.quantity).unwrap_or(*entry);
        }
    }
    let mut sym_intents_refs: BTreeMap<String, Vec<OrderIntent>> = BTreeMap::new();
    for ord in &approved_orders {
        let sym = canonicalize_symbol(&ord.symbol);
        if !sym.is_empty() {
            sym_intents_refs.entry(sym).or_default().push(ord.clone());
        }
    }

    let mut sym_intent_counts: BTreeMap<String, usize> = BTreeMap::new();
    for ord in &approved_orders {
        let sym = canonicalize_symbol(&ord.symbol);
        *sym_intent_counts.entry(sym).or_insert(0) += 1;
    }

    // P0-1: Partition open_orders strictly into `agent_owned` vs `foreign_orders`.
    // Include agent-managed exit orders (`exit_*` client_order_id, tracked PendingExitPlan exit IDs,
    // and bracket child legs parented to tracked agent entries) so cancel-before-close works cleanly
    // while strictly preserving human/manual foreign orders.
    let owned = order_context::ownership(open_orders, agent_order_prefix, tracked_exit_order_ids, tracked_entry_order_ids);
    let mut agent_open_by_sym: BTreeMap<String, Vec<&OpenOrder>> = BTreeMap::new();
    let mut foreign_open_by_sym: BTreeMap<String, Vec<&OpenOrder>> = BTreeMap::new();
    for open in open_orders {
        let sym = canonicalize_symbol(&open.symbol);
        if sym.is_empty() {
            continue;
        }
        let is_agent_owned = owned(open);
        if is_agent_owned {
            agent_open_by_sym.entry(sym).or_default().push(open);
        } else {
            foreign_open_by_sym.entry(sym).or_default().push(open);
        }
    }

    let mut candidate_submit = Vec::with_capacity(approved_orders.len());
    let mut orders_skipped_duplicate: usize = 0;
    let mut has_preserved_prefixed_agent_orders = false;
    let mut seen_cancel_refs: HashSet<String> = HashSet::new();
    let mut cancel_queue: Vec<&OpenOrder> = Vec::new();

    for intent in approved_orders {
        let sym = canonicalize_symbol(&intent.symbol);

        // P0-1: NEVER cancel foreign/manual open orders! Reject conflicting agent order fail-closed.
        if let Some(foreign_list) = foreign_open_by_sym.get(&sym) {
            if let Some(conflict) = foreign_list.iter().find(|f| {
                is_foreign_order_conflict(f, &intent, risk_policy, pre_snapshot, spot_prices)
            }) {
                tracing::warn!(
                    symbol = %sym,
                    foreign_order_id = %conflict.broker_order_ref,
                    foreign_client_order_id = %conflict.client_order_id,
                    "preserving foreign/manual open order; rejecting conflicting agent order fail-closed"
                );
                rejected_orders.push(RejectedOrder {
                    order: intent,
                    code: "FOREIGN_OPEN_ORDER_CONFLICT".to_string(),
                    reason: format!(
                        "foreign/manual open order {} (`{}`) exists on {sym}; agent will never cancel non-owned orders",
                        conflict.broker_order_ref, conflict.client_order_id
                    ),
                });
                continue;
            }
        }

        let sym_agent_open = agent_open_by_sym.get(&sym);
        let single_intent = sym_intent_counts.get(&sym).copied().unwrap_or(0) == 1;

        if single_intent
            && sym_agent_open
                .is_some_and(|list| list.len() == 1 && is_matching_resting_order(list[0], &intent))
        {
            orders_skipped_duplicate += 1;
            if let Some(existing) = sym_agent_open.and_then(|list| list.first()) {
                tracing::info!(
                    symbol = %sym,
                    broker_order_ref = %existing.broker_order_ref,
                    side = %existing.side.as_wire_str(),
                    remaining_qty = %existing.remaining_quantity,
                    "skipping duplicate order; identical agent-owned resting open order already exists"
                );
            }
            continue;
        }

        if let Some(list) = sym_agent_open {
            let sym_intents_vec: Vec<&OrderIntent> = sym_intents_refs
                .get(&sym)
                .map(|v| v.iter().collect())
                .unwrap_or_default();
            let pos_qty = pos_qty_by_sym.get(&sym).copied().unwrap_or(FixedDecimal::ZERO);
            for open in list {
                if should_preserve_agent_open_order(
                    open,
                    &sym_intents_vec,
                    pos_qty,
                    tracked_exit_order_ids,
                    tracked_entry_order_ids,
                    is_closed_or_ext,
                ) {
                    if !agent_order_prefix.is_empty()
                        && (open.client_order_id.starts_with(agent_order_prefix)
                            || open.client_order_id.starts_with("exit_ag_"))
                    {
                        has_preserved_prefixed_agent_orders = true;
                    }
                    tracing::info!(
                        symbol = %sym,
                        broker_order_ref = %open.broker_order_ref,
                        side = %open.side.as_wire_str(),
                        "preserving protective exit / resting RTH bracket order during open-order reconciliation"
                    );
                    continue;
                }
                if seen_cancel_refs.insert(open.broker_order_ref.clone()) {
                    cancel_queue.push(open);
                }
            }
        }
        candidate_submit.push(intent);
    }

    if dry_run || (cancel_queue.is_empty() && !has_preserved_prefixed_agent_orders) {
        if dry_run && !cancel_queue.is_empty() {
            tracing::info!(
                count = cancel_queue.len(),
                "dry-run: skipping broker cancellation of agent-owned open order(s)"
            );
        }
        return Ok(OpenOrderReconciliation {
            orders_to_submit: candidate_submit,
            orders_cancelled: 0,
            orders_skipped_duplicate,
            refreshed_open_orders: None,
        });
    }

    let mut orders_cancelled: usize = 0;
    // Track (broker_order_ref, symbol, initial_filled_qty) for EVERY cancel attempt (204, 404, 422)
    let mut pending_clear: Vec<(String, String, FixedDecimal)> = Vec::new();
    let mut failed_cancel_symbols: BTreeMap<String, String> = BTreeMap::new();
    let mut filled_during_cancel_symbols: BTreeMap<String, String> = BTreeMap::new();

    for open in cancel_queue {
        let sym_up = canonicalize_symbol(&open.symbol);
        tracing::info!(
            symbol = %sym_up,
            broker_order_ref = %open.broker_order_ref,
            side = %open.side.as_wire_str(),
            remaining_qty = %open.remaining_quantity,
            "cancelling agent-owned conflicting or replaced resting open order before submission"
        );
        match broker.cancel_order(&open.broker_order_ref).await {
            Ok(()) => {
                orders_cancelled += 1;
                pending_clear.push((
                    open.broker_order_ref.clone(),
                    sym_up,
                    open.filled_quantity,
                ));
            }
            Err(BrokerError::HttpStatus { status, body }) if status == 404 || status == 422 => {
                tracing::info!(
                    symbol = %sym_up,
                    broker_order_ref = %open.broker_order_ref,
                    status,
                    body = %body,
                    "open order no longer cancelable (likely filled or already closed); verifying terminal fill state"
                );
                pending_clear.push((
                    open.broker_order_ref.clone(),
                    sym_up,
                    open.filled_quantity,
                ));
            }
            Err(err) => {
                tracing::warn!(
                    symbol = %sym_up,
                    broker_order_ref = %open.broker_order_ref,
                    error = %err,
                    "failed to cancel agent-owned open order; blocking replacement fail-closed"
                );
                failed_cancel_symbols
                    .entry(sym_up)
                    .or_insert_with(|| err.to_string());
            }
        }
    }

    // P0-2: Initialize `still_open_ids = pending_clear.clone()` so ANY poll error or timeout FAILS CLOSED!
    let mut latest_open_after_cancel: Option<Vec<OpenOrder>> = None;
    if !pending_clear.is_empty() {
        let mut still_open_ids = pending_clear.clone();
        const MAX_POLL_ATTEMPTS: usize = 15;
        for attempt in 0..MAX_POLL_ATTEMPTS {
            match broker.list_open_orders().await {
                Ok(latest_open) => {
                    let open_refs: HashSet<&str> = latest_open
                        .iter()
                        .map(|o| o.broker_order_ref.as_str())
                        .collect();
                    still_open_ids = pending_clear
                        .iter()
                        .filter(|(id, _, _)| open_refs.contains(id.as_str()))
                        .cloned()
                        .collect();
                    latest_open_after_cancel = Some(latest_open);
                    if still_open_ids.is_empty() {
                        break;
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "failed to poll open orders after cancellation; failing closed"
                    );
                    for (_, sym, _) in &still_open_ids {
                        failed_cancel_symbols.entry(sym.clone()).or_insert_with(|| {
                            format!("post-cancel open-order poll error: {err}")
                        });
                    }
                    break;
                }
            }
            if attempt + 1 < MAX_POLL_ATTEMPTS {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }
        for (id, sym, _) in &still_open_ids {
            failed_cancel_symbols.entry(sym.clone()).or_insert_with(|| {
                format!("conflicting open order {id} remained open after cancellation poll window")
            });
        }

        // P0-2: Verify terminal state + `final_filled_qty` for EVERY cancelled order (204, 404, 422)!
        let still_open_set: HashSet<&str> = still_open_ids
            .iter()
            .map(|(id, _, _)| id.as_str())
            .collect();
        for (id, sym, initial_filled_qty) in &pending_clear {
            if still_open_set.contains(id.as_str()) {
                continue;
            }
            match broker.get_order_status(id).await {
                Ok(status_snap) => {
                    let status_lower = status_snap.status.trim().to_ascii_lowercase();
                    if status_lower == "filled" || status_snap.filled_quantity > *initial_filled_qty
                    {
                        tracing::warn!(
                            symbol = %sym,
                            order_id = %id,
                            status = %status_snap.status,
                            initial_filled = %initial_filled_qty,
                            final_filled = %status_snap.filled_quantity,
                            "cancelled order filled during cancel race; blocking replacement fail-closed"
                        );
                        filled_during_cancel_symbols
                            .entry(sym.clone())
                            .or_insert_with(|| {
                                format!(
                                    "resting order {id} filled during cancel (status={}, filled_qty {} -> {})",
                                    status_snap.status, initial_filled_qty, status_snap.filled_quantity
                                )
                            });
                    } else if status_lower == "replaced" {
                        tracing::warn!(
                            symbol = %sym,
                            order_id = %id,
                            status = %status_snap.status,
                            "cancelled order transitioned to replaced during cancel race; blocking replacement fail-closed to prevent duplicate order"
                        );
                        failed_cancel_symbols
                            .entry(sym.clone())
                            .or_insert_with(|| {
                                format!(
                                    "resting order {id} transitioned to replaced during cancel (status={}); blocking replacement fail-closed",
                                    status_snap.status
                                )
                            });
                    } else if !status_snap.is_terminal() {
                        failed_cancel_symbols
                            .entry(sym.clone())
                            .or_insert_with(|| {
                                format!(
                                    "cancelled order {id} is not in terminal state (status={})",
                                    status_snap.status
                                )
                            });
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        symbol = %sym,
                        order_id = %id,
                        error = %err,
                        "get_order_status failed after cancel; blocking replacement fail-closed"
                    );
                    failed_cancel_symbols
                        .entry(sym.clone())
                        .or_insert_with(|| format!("failed to verify terminal status for {id}: {err}"));
                }
            }
        }
    }

    let mut surviving_candidates = Vec::with_capacity(candidate_submit.len());
    for ord in candidate_submit {
        let sym_up = canonicalize_symbol(&ord.symbol);
        if let Some(reason) = filled_during_cancel_symbols.get(&sym_up) {
            rejected_orders.push(RejectedOrder {
                order: ord,
                code: "OPEN_ORDER_FILLED_DURING_CANCEL".to_string(),
                reason: reason.clone(),
            });
            continue;
        }
        if let Some(reason) = failed_cancel_symbols.get(&sym_up) {
            rejected_orders.push(RejectedOrder {
                order: ord,
                code: "OPEN_ORDER_CANCEL_FAILED".to_string(),
                reason: format!("failed to clear conflicting open order for {sym_up}: {reason}"),
            });
            continue;
        }
        surviving_candidates.push(ord);
    }

    // P0-2: Whenever ANY cancel settled OR preserved agent-owned resting orders remain, re-evaluate
    // the FULL combined surviving batch with `agent_order_prefix: None` so preserved/un-cancelled
    // agent orders count toward exposure, buying power, and crossing checks!
    let (final_submit, refreshed_open_orders) = if (!pending_clear.is_empty()
        || has_preserved_prefixed_agent_orders)
        && !surviving_candidates.is_empty()
    {
        if !pending_clear.is_empty() {
            *pre_snapshot = broker.get_account_snapshot().await?;
            funding_ledger.apply_to_pre_snapshot(pre_snapshot, cumulative_realized_pnl);
        }
        let (refreshed_open, did_refresh) = match latest_open_after_cancel {
            Some(list) => (list, true),
            None if !pending_clear.is_empty() => (broker.list_open_orders().await?, true),
            None => (open_orders.to_vec(), false),
        };
        let refreshed_ctx = RiskEvalContext {
            now_utc: if pending_clear.is_empty() {
                base_risk_ctx.now_utc
            } else {
                now_override.unwrap_or_else(Utc::now)
            },
            open_orders: &refreshed_open,
            agent_order_prefix: None,
            market_clock: base_risk_ctx.market_clock,
            asset_specs: base_risk_ctx.asset_specs,
            live_quotes: base_risk_ctx.live_quotes,
            daily_stats: base_risk_ctx.daily_stats,
            kill_switch_active: base_risk_ctx.kill_switch_active,
            kill_switch_allow_risk_reducing: base_risk_ctx.kill_switch_allow_risk_reducing,
            is_live: base_risk_ctx.is_live,
            managed_symbols_allowlist: base_risk_ctx.managed_symbols_allowlist,
            schedule_mode: base_risk_ctx.schedule_mode,
            broker_supports_bracket_orders: base_risk_ctx.broker_supports_bracket_orders,
            wash_sale_cooldowns: base_risk_ctx.wash_sale_cooldowns,
            wash_sale_history_unavailable: base_risk_ctx.wash_sale_history_unavailable,
            same_session_closed: base_risk_ctx.same_session_closed,
            require_live_option_quotes: base_risk_ctx.require_live_option_quotes,
            market_cycle: base_risk_ctx.market_cycle,
            option_contracts: base_risk_ctx.option_contracts,
            quotes: base_risk_ctx.quotes,
            ground_truth: base_risk_ctx.ground_truth,
            desk_cards: base_risk_ctx.desk_cards,
            instrument_inverse_flags: base_risk_ctx.instrument_inverse_flags,
            ground_truth_unavailable: base_risk_ctx.ground_truth_unavailable,
            symbol_cooldowns: base_risk_ctx.symbol_cooldowns,
        };
        let re_eval = evaluate_for_mandate(
            risk_policy,
            pre_snapshot,
            spot_prices,
            surviving_candidates,
            &refreshed_ctx,
            mandate,
        );
        rejected_orders.extend(re_eval.rejected);
        (re_eval.approved, did_refresh.then_some(refreshed_open))
    } else {
        (surviving_candidates, latest_open_after_cancel)
    };

    Ok(OpenOrderReconciliation {
        orders_to_submit: final_submit,
        orders_cancelled,
        orders_skipped_duplicate,
        refreshed_open_orders,
    })
}

fn broker_fills_to_wire(
    fills: &[BrokerFill],
    fill_commit_map: &BTreeMap<String, (String, String)>,
) -> Result<Vec<TelemetryFillProto>, DecimalError> {
    let mut wire_fills = Vec::with_capacity(fills.len());
    for f in fills {
        let (commit_id, reveal_nonce) = fill_commit_map
            .get(&f.client_fill_id)
            .map(|(cid, nonce)| (cid.as_str(), nonce.as_str()))
            .unwrap_or(("", ""));
        wire_fills.push(TelemetryFillProto {
            client_fill_id: f.client_fill_id.clone(),
            intent_commit_id: commit_id.to_string(),
            intent_reveal_nonce: reveal_nonce.to_string(),
            symbol: f.symbol.clone(),
            asset_type: f.asset_type.as_wire_str().to_string(),
            side: f.side.as_wire_str().to_string(),
            order_type: f.order_type.as_wire_str().to_string(),
            quantity: DecimalValue::from_fixed(f.quantity)?,
            fill_price: DecimalValue::from_fixed(f.fill_price)?,
            notional: DecimalValue::from_fixed(f.notional)?,
            fee: DecimalValue::from_fixed(f.fee)?,
            realized_pnl: DecimalValue::from_fixed(f.realized_pnl)?,
            option_type: f.option_type.clone().unwrap_or_default(),
            strike: f.strike.map(DecimalValue::from_fixed).transpose()?,
            expiration: f.expiration.clone().unwrap_or_default(),
            executed_at_utc: f.executed_at_utc.clone(),
            broker_order_ref: f.broker_order_ref.clone(),
            rationale: f.rationale.clone(),
        });
    }
    Ok(wire_fills)
}

/// Per-cycle request budget for delayed / historical fill sync so it can never drain the shared
/// per-key telemetry rate bucket (intent commits always run first).
#[derive(Debug, Clone, Copy)]
struct DelayedSyncBudget {
    /// Maximum batch POSTs per cycle.
    max_batches: usize,
    /// Maximum single-fill fallback POSTs per cycle after a batch-level 422.
    max_single_fallbacks: usize,
}

impl Default for DelayedSyncBudget {
    fn default() -> Self {
        Self {
            max_batches: 2,
            max_single_fallbacks: 5,
        }
    }
}

/// Outcome of a best-effort fills push (never aborts the trading cycle).
#[derive(Debug, Default)]
struct FillsPushReport {
    synced_ids: Vec<String>,
    /// Fills individually rejected with HTTP 422 (permanently unverifiable, e.g. outside the
    /// server price band); remembered so they are not retried every cycle.
    unverifiable_ids: Vec<String>,
    errors: Vec<String>,
}

fn accepted_fill_ids(chunk: &[BrokerFill], resp: &crate::wire::TelemetryFillsBatchResponse) -> Vec<String> {
    // P1-1: Only mark fills synced when accepted (never mark rejected fills as synced!)
    if resp.rejected_count == 0 {
        return chunk.iter().map(|f| f.client_fill_id.clone()).collect();
    }
    let accepted_entities: HashSet<&str> = resp
        .receipts
        .iter()
        .filter(|r| r.accepted)
        .map(|r| r.entity_id.as_str())
        .collect();
    chunk
        .iter()
        .filter(|f| accepted_entities.contains(f.client_fill_id.as_str()))
        .map(|f| f.client_fill_id.clone())
        .collect()
}

fn is_rate_limited(err: &QuantVibeClientError) -> bool {
    matches!(err, QuantVibeClientError::HttpStatus { status: 429, .. })
}

fn is_subscription_required(err: &QuantVibeClientError) -> bool {
    matches!(err, QuantVibeClientError::SubscriptionRequired(_))
}

fn record_subscription_warning(warnings: &mut Vec<String>, err: &QuantVibeClientError) -> bool {
    if is_subscription_required(err) {
        let msg = err.to_string();
        tracing::warn!(
            warning = %msg,
            "QuantVibe Intel subscription required (HTTP 402); continuing without gated data"
        );
        if !warnings.contains(&msg) {
            warnings.push(msg);
        }
        true
    } else {
        false
    }
}

/// Pushes fills in `MAX_FILLS_PER_BATCH` chunks. With a `budget` (delayed sync), a batch-level
/// HTTP 422 falls back to bounded single-fill pushes so one permanently-invalid historical fill
/// cannot block the rest; a 429 stops the sync for this cycle. All failures are reported as
/// redacted strings and never abort the cycle.
#[allow(clippy::too_many_arguments)]
async fn push_fills_batched(
    config: &AgentConfig,
    client: &QuantVibeClient,
    run_id: &str,
    key_prefix: &str,
    execution_env: crate::wire::ExecutionEnvWire,
    fills: &[BrokerFill],
    fill_commit_map: &BTreeMap<String, (String, String)>,
    budget: Option<DelayedSyncBudget>,
) -> FillsPushReport {
    let mut report = FillsPushReport::default();
    if fills.is_empty() {
        return report;
    }
    let total_chunks = fills.len().div_ceil(MAX_FILLS_PER_BATCH);
    let mut singles_used: usize = 0;

    for (chunk_idx, chunk) in fills.chunks(MAX_FILLS_PER_BATCH).enumerate() {
        if let Some(b) = budget {
            if chunk_idx >= b.max_batches {
                tracing::info!(
                    remaining_fills = fills.len() - chunk_idx * MAX_FILLS_PER_BATCH,
                    "delayed fill sync budget exhausted for this cycle; deferring remaining fills"
                );
                break;
            }
        }
        let idem_key = if total_chunks == 1 {
            format!("{key_prefix}-{run_id}")
        } else {
            format!("{key_prefix}-{run_id}-{chunk_idx}")
        };
        let wire_fills = match broker_fills_to_wire(chunk, fill_commit_map) {
            Ok(w) => w,
            Err(err) => {
                report.errors.push(format!("fill encoding failed: {err}"));
                continue;
            }
        };
        let req = TelemetryFillsBatchRequest {
            agent_id: config.agent_id.clone(),
            idempotency_key: idem_key,
            execution_env,
            fills: wire_fills,
        };

        match client.push_fills(&config.agent_id, &req).await {
            Ok(resp) => {
                if resp.rejected_count > 0 {
                    for rcpt in resp.receipts.iter().filter(|r| !r.accepted) {
                        tracing::warn!(
                            key_prefix,
                            entity_id = %rcpt.entity_id,
                            reason = %rcpt.rejection_reason,
                            "telemetry fill receipt rejected by platform"
                        );
                        report.errors.push(format!(
                            "{key_prefix} fill {} rejected: {}",
                            rcpt.entity_id, rcpt.rejection_reason
                        ));
                    }
                }
                report.synced_ids.extend(accepted_fill_ids(chunk, &resp));
            }
            Err(QuantVibeClientError::HttpStatus { status: 422, .. })
                if budget.is_some() && chunk.len() > 1 =>
            {
                let max_singles = budget.map_or(0, |b| b.max_single_fallbacks);
                for (item_idx, fill) in chunk.iter().enumerate() {
                    if singles_used >= max_singles {
                        tracing::info!("delayed fill single-push budget exhausted; deferring remaining fills");
                        break;
                    }
                    singles_used += 1;
                    let single_wire =
                        match broker_fills_to_wire(std::slice::from_ref(fill), fill_commit_map) {
                            Ok(w) => w,
                            Err(err) => {
                                report.errors.push(format!("fill encoding failed: {err}"));
                                continue;
                            }
                        };
                    let single_req = TelemetryFillsBatchRequest {
                        agent_id: config.agent_id.clone(),
                        idempotency_key: format!("{key_prefix}-{run_id}-{chunk_idx}-{item_idx}"),
                        execution_env,
                        fills: single_wire,
                    };
                    match client.push_fills(&config.agent_id, &single_req).await {
                        Ok(resp) if resp.rejected_count == 0 => {
                            report.synced_ids.push(fill.client_fill_id.clone());
                        }
                        Ok(resp) => {
                            tracing::warn!(
                                client_fill_id = %fill.client_fill_id,
                                rejected_count = resp.rejected_count,
                                "delayed fill reported rejected by telemetry endpoint; NOT marking synced"
                            );
                        }
                        Err(QuantVibeClientError::HttpStatus { status: 422, body, .. }) => {
                            tracing::warn!(
                                client_fill_id = %fill.client_fill_id,
                                symbol = %fill.symbol,
                                body = %body,
                                "delayed fill permanently rejected (HTTP 422); marking unverifiable"
                            );
                            report.unverifiable_ids.push(fill.client_fill_id.clone());
                        }
                        Err(err) if is_rate_limited(&err) || is_subscription_required(&err) => {
                            report.errors.push(format!(
                                "delayed fill sync halted: {}",
                                redact_secrets(&err.to_string(), &[])
                            ));
                            return report;
                        }
                        Err(err) => {
                            report.errors.push(format!(
                                "delayed fill push failed for {}: {}",
                                fill.client_fill_id,
                                redact_secrets(&err.to_string(), &[])
                            ));
                        }
                    }
                }
            }
            Err(QuantVibeClientError::HttpStatus {
                status: 422, body, ..
            }) if budget.is_some() && chunk.len() == 1 => {
                let fill = &chunk[0];
                tracing::warn!(
                    client_fill_id = %fill.client_fill_id,
                    symbol = %fill.symbol,
                    body = %body,
                    "delayed fill permanently rejected (HTTP 422); marking unverifiable"
                );
                report.unverifiable_ids.push(fill.client_fill_id.clone());
            }
            Err(err) => {
                let msg = redact_secrets(&err.to_string(), &[]);
                tracing::warn!(
                    key_prefix,
                    error = %msg,
                    "fill telemetry push failed; continuing cycle (fills retried on a later cycle)"
                );
                report.errors.push(format!("{key_prefix} push failed: {msg}"));
                if is_rate_limited(&err) || is_subscription_required(&err) {
                    return report;
                }
            }
        }
    }

    report
}

fn is_terminal_open_order_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "filled"
            | "canceled"
            | "cancelled"
            | "replaced"
            | "expired"
            | "rejected"
            | "suspended"
            | "done_for_day"
    )
}

fn positive_finite_price(dec: Option<FixedDecimal>) -> Option<f64> {
    dec.map(FixedDecimal::to_f64)
        .filter(|v| v.is_finite() && *v > 0.0)
}

fn to_telemetry_linked_order(order: &OpenOrder) -> TelemetryLinkedOrder {
    let order_id = if !order.broker_order_ref.trim().is_empty() {
        order.broker_order_ref.trim().to_string()
    } else {
        order.client_order_id.trim().to_string()
    };
    TelemetryLinkedOrder {
        order_id,
        order_type: order.order_type.as_wire_str().to_string(),
        status: order.status.trim().to_string(),
        stop_price: positive_finite_price(order.stop_price),
        limit_price: positive_finite_price(order.limit_price),
    }
}

fn match_position_bracket_protection(
    symbol: &str,
    quantity: FixedDecimal,
    open_orders: &[OpenOrder],
) -> (
    Option<f64>,
    Option<f64>,
    Option<TelemetryLinkedOrder>,
    Option<TelemetryLinkedOrder>,
) {
    if quantity.is_zero() {
        return (None, None, None, None);
    }
    let is_short = quantity.is_negative();
    let expected_exit_side = if is_short {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    };

    let mut stop_candidates: Vec<&OpenOrder> = Vec::new();
    let mut target_candidates: Vec<&OpenOrder> = Vec::new();
    for order in open_orders {
        if !symbols_equal(&order.symbol, symbol)
            || order.side != expected_exit_side
            || !order.remaining_quantity.is_positive()
            || is_terminal_open_order_status(&order.status)
        {
            continue;
        }
        let has_stop_price = order.stop_price.is_some_and(FixedDecimal::is_positive);
        if matches!(order.order_type, OrderType::Stop | OrderType::StopLimit) || has_stop_price {
            stop_candidates.push(order);
        } else if order.order_type == OrderType::Limit {
            target_candidates.push(order);
        }
    }

    stop_candidates.sort_by(|a, b| {
        let pa = positive_finite_price(a.stop_price).or_else(|| positive_finite_price(a.limit_price));
        let pb = positive_finite_price(b.stop_price).or_else(|| positive_finite_price(b.limit_price));
        let ord = match (pa, pb) {
            (Some(va), Some(vb)) => {
                if is_short {
                    va.total_cmp(&vb)
                } else {
                    vb.total_cmp(&va)
                }
            }
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };
        ord.then_with(|| a.broker_order_ref.cmp(&b.broker_order_ref))
    });

    target_candidates.sort_by(|a, b| {
        let pa = positive_finite_price(a.limit_price);
        let pb = positive_finite_price(b.limit_price);
        let ord = match (pa, pb) {
            (Some(va), Some(vb)) => {
                if is_short {
                    vb.total_cmp(&va)
                } else {
                    va.total_cmp(&vb)
                }
            }
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };
        ord.then_with(|| a.broker_order_ref.cmp(&b.broker_order_ref))
    });

    let stop_order = stop_candidates.first().copied().map(to_telemetry_linked_order);
    let stop_loss = stop_order
        .as_ref()
        .and_then(|o| o.stop_price.or(o.limit_price));
    let reverse_target_order = target_candidates
        .first()
        .copied()
        .map(to_telemetry_linked_order);
    let take_profit = reverse_target_order.as_ref().and_then(|o| o.limit_price);
    (stop_loss, take_profit, stop_order, reverse_target_order)
}

fn build_snapshot_request(
    agent_id: &str,
    idempotency_key: &str,
    execution_env: crate::wire::ExecutionEnvWire,
    snap: &AccountSnapshot,
    net_cash_flow_usd: Option<FixedDecimal>,
    open_orders: Option<&[OpenOrder]>,
) -> Result<TelemetrySnapshotRequest, DecimalError> {
    let mut positions = Vec::with_capacity(snap.positions.len());
    for p in &snap.positions {
        let (protection_reported, stop_loss, take_profit, stop_order, reverse_target_order) =
            match open_orders {
                Some(orders) => {
                    let (sl, tp, sl_ord, tp_ord) =
                        match_position_bracket_protection(&p.symbol, p.quantity, orders);
                    (Some(true), sl, tp, sl_ord, tp_ord)
                }
                None => (None, None, None, None, None),
            };
        positions.push(TelemetryPositionProto {
            symbol: p.symbol.clone(),
            asset_type: p.asset_type.as_wire_str().to_string(),
            quantity: DecimalValue::from_fixed(p.quantity)?,
            avg_cost: DecimalValue::from_fixed(p.avg_cost)?,
            mark_price: DecimalValue::from_fixed(p.mark_price)?,
            market_value: DecimalValue::from_fixed(p.market_value)?,
            unrealized_pnl: DecimalValue::from_fixed(p.unrealized_pnl)?,
            option_type: p.option_type.clone().unwrap_or_default(),
            strike: p.strike.map(DecimalValue::from_fixed).transpose()?,
            expiration: p.expiration.clone().unwrap_or_default(),
            stop_loss,
            take_profit,
            protection_reported,
            stop_order,
            reverse_target_order,
        });
    }

    Ok(TelemetrySnapshotRequest {
        agent_id: agent_id.to_string(),
        idempotency_key: idempotency_key.to_string(),
        execution_env,
        as_of_utc: snap.as_of_utc.clone(),
        equity_nav: DecimalValue::from_fixed(snap.equity_nav)?,
        cash: DecimalValue::from_fixed(snap.cash)?,
        buying_power: Some(DecimalValue::from_fixed(snap.buying_power)?),
        realized_pnl: DecimalValue::from_fixed(snap.realized_pnl)?,
        unrealized_pnl: DecimalValue::from_fixed(snap.unrealized_pnl)?,
        roi_pct: DecimalValue::from_fixed(snap.roi_pct)?,
        drawdown_pct: DecimalValue::from_fixed(snap.drawdown_pct)?,
        net_cash_flow_usd: net_cash_flow_usd.map(DecimalValue::from_fixed).transpose()?,
        positions,
    })
}

fn parse_quotes_response(val: &Value) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    let target = val.get("quotes").unwrap_or(val);
    if let Some(arr) = target.as_array() {
        for item in arr {
            if let Some(sym) = item.get("symbol").and_then(Value::as_str) {
                let canon = canonicalize_symbol(sym);
                if !canon.is_empty() {
                    out.insert(canon, item.clone());
                }
            }
        }
    } else if let Some(obj) = target.as_object() {
        for (k, v) in obj {
            let canon = canonicalize_symbol(k);
            if !canon.is_empty() {
                out.insert(canon, v.clone());
            }
        }
    }
    out
}

/// Server-side cap on symbols per `/api/v1/platform/quotes` request.
pub const MAX_QUOTE_SYMBOLS_PER_REQUEST: usize = 25;

/// Fetches quotes in chunks of `MAX_QUOTE_SYMBOLS_PER_REQUEST` (the server silently truncates
/// longer lists). Returns the first error only when EVERY chunk failed.
pub async fn fetch_quotes_chunked(
    client: &QuantVibeClient,
    symbols: &[String],
) -> Result<BTreeMap<String, Value>, QuantVibeClientError> {
    let mut out = BTreeMap::new();
    let mut first_err: Option<QuantVibeClientError> = None;
    let mut any_ok = false;
    let clean: Vec<String> = symbols
        .iter()
        .filter_map(|s| is_candidate_ticker(s))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for chunk in clean.chunks(MAX_QUOTE_SYMBOLS_PER_REQUEST) {
        match client.get_quotes(chunk).await {
            Ok(val) => {
                any_ok = true;
                out.extend(parse_quotes_response(&val));
            }
            Err(err) => {
                let stop_early = is_subscription_required(&err);
                tracing::warn!(error = %err, symbols = chunk.len(), "quote chunk fetch failed");
                first_err.get_or_insert(err);
                if stop_early {
                    break;
                }
            }
        }
    }
    match first_err {
        Some(err) if !any_ok => Err(err),
        _ => Ok(out),
    }
}

fn quote_decimal_field(v: &Value, keys: &[&str]) -> Option<FixedDecimal> {
    for key in keys {
        let Some(field) = v.get(*key) else {
            continue;
        };
        let parsed = if let Some(f) = field.as_f64() {
            FixedDecimal::from_f64_checked(f).ok()
        } else if let Some(s) = field.as_str() {
            FixedDecimal::from_str_rounded(s).ok()
        } else if field.is_object() {
            serde_json::from_value::<DecimalValue>(field.clone())
                .ok()
                .and_then(|d| d.to_fixed().ok())
        } else {
            None
        };
        if let Some(px) = parsed.filter(|p| p.is_positive()) {
            return Some(px);
        }
    }
    None
}

/// Computes a positive mid-price (or `last_price` fallback) from a [`LiveQuote`].
pub fn live_quote_mid_or_last(q: &LiveQuote) -> Option<FixedDecimal> {
    let last = q.last_price.filter(|p| p.is_positive());
    match (
        q.bid_price.filter(|p| p.is_positive()),
        q.ask_price.filter(|p| p.is_positive()),
    ) {
        (Some(b), Some(a)) if a >= b => {
            if let Some(lp) = last {
                if live_quote_has_wide_spread(q) {
                    return Some(lp);
                }
            }
            let two = FixedDecimal::from_i64(2).unwrap();
            b.checked_add(a).and_then(|s| s.checked_div(two)).ok()
        }
        _ => last
            .or_else(|| q.bid_price.filter(|p| p.is_positive()))
            .or_else(|| q.ask_price.filter(|p| p.is_positive())),
    }
}

/// Returns `true` when `candidate` (broker quote) should replace `existing` (platform quote).
/// Never allows an older broker quote (e.g. Friday Alpaca IEX during Pre-Market/After-Hours)
/// to overwrite a strictly fresher platform quote, while allowing fresher/equal RTH/SIP/BOATS
/// broker quotes to win.
#[cfg(test)]
pub(crate) fn should_prefer_broker_quote(
    existing: Option<&LiveQuote>,
    candidate: &LiveQuote,
) -> bool {
    should_prefer_broker_quote_at(existing, candidate, None)
}

/// Tolerance for cross-host/NTP clock skew on live Stage A quotes (matches `risk.rs` 5s gate).
const MAX_STAGE_A_QUOTE_FUTURE_SKEW_SECS: i64 = 5;

pub(crate) fn should_prefer_broker_quote_at(
    existing: Option<&LiveQuote>,
    candidate: &LiveQuote,
    now_utc: Option<DateTime<Utc>>,
) -> bool {
    let parse_ts = |q: &LiveQuote| {
        q.timestamp_utc
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s.trim()).ok())
            .map(|dt| dt.with_timezone(&Utc))
    };
    let max_future = now_utc.map(|now| now + chrono::Duration::seconds(MAX_STAGE_A_QUOTE_FUTURE_SKEW_SECS));
    let cand_ts = parse_ts(candidate);
    let cand_future = match (max_future, cand_ts) {
        (Some(limit), Some(ct)) => ct > limit,
        _ => false,
    };
    let Some(ex) = existing else {
        return !cand_future;
    };
    let ex_ts = parse_ts(ex);
    let ex_future = match (max_future, ex_ts) {
        (Some(limit), Some(et)) => et > limit,
        _ => false,
    };
    if cand_future {
        return false;
    }
    if ex_future {
        // Never allow a future-timestamped platform quote to block a valid non-future broker quote.
        return cand_ts.is_some();
    }
    match (ex_ts, cand_ts) {
        (Some(et), Some(ct)) => ct >= et,
        (Some(_), None) => false,
        (None, Some(_)) => true,
        (None, None) => candidate.bid_price.is_some() || candidate.ask_price.is_some(),
    }
}

/// Merges platform quotes with broker live quotes (e.g. Alpaca `/v2/stocks/quotes/latest`).
/// Broker live bid/ask/timestamp override platform fields ONLY when at least as fresh.
pub async fn build_stage_a_live_quotes(
    platform_quotes: &BTreeMap<String, Value>,
    broker: &dyn Broker,
    symbols: &[String],
) -> BTreeMap<String, LiveQuote> {
    build_stage_a_live_quotes_at(platform_quotes, broker, symbols, None).await
}

pub(crate) async fn build_stage_a_live_quotes_at(
    platform_quotes: &BTreeMap<String, Value>,
    broker: &dyn Broker,
    symbols: &[String],
    now_utc: Option<DateTime<Utc>>,
) -> BTreeMap<String, LiveQuote> {
    let mut out = parse_live_quotes(platform_quotes);
    if !symbols.is_empty() {
        if let Ok(broker_quotes) = broker.get_latest_quotes(symbols).await {
            let eval_now = now_utc.unwrap_or_else(Utc::now);
            let max_future =
                eval_now + chrono::Duration::seconds(MAX_STAGE_A_QUOTE_FUTURE_SKEW_SECS);
            for (raw_sym, mut q) in broker_quotes {
                let sym = canonicalize_symbol(&raw_sym);
                if sym.is_empty() {
                    continue;
                }
                q.symbol = sym.clone();
                if let Some(ts) = q
                    .timestamp_utc
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s.trim()).ok())
                    .map(|dt| dt.with_timezone(&Utc))
                {
                    if ts > max_future {
                        tracing::warn!(
                            symbol = %sym,
                            timestamp_utc = %ts,
                            now_utc = %eval_now,
                            "ignoring future-timestamped broker quote in Stage A merge"
                        );
                        continue;
                    }
                }
                if should_prefer_broker_quote_at(out.get(&sym), &q, Some(eval_now)) {
                    out.insert(sym, q);
                } else if let Some(existing) = out.get_mut(&sym) {
                    let missing_book = match (
                        existing.bid_price.filter(|p| p.is_positive()),
                        existing.ask_price.filter(|p| p.is_positive()),
                    ) {
                        (Some(b), Some(a)) => a < b,
                        _ => true,
                    };
                    if missing_book {
                        if let (Some(b), Some(a)) = (
                            q.bid_price.filter(|p| p.is_positive()),
                            q.ask_price.filter(|p| p.is_positive()),
                        ) {
                            let parsed_pair = existing
                                .timestamp_utc
                                .as_deref()
                                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s.trim()).ok())
                                .zip(q.timestamp_utc.as_deref().and_then(|s| {
                                    chrono::DateTime::parse_from_rfc3339(s.trim()).ok()
                                }));
                            let within_60s =
                                parsed_pair.is_some_and(|(et, ct)| (et - ct).num_seconds().abs() <= 60);
                            if a >= b && within_60s {
                                existing.bid_price = Some(b);
                                existing.ask_price = Some(a);
                                if let Some((et, ct)) = parsed_pair {
                                    if ct < et {
                                        existing.timestamp_utc = q.timestamp_utc.clone();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    out
}

/// Builds Stage A `LiveQuote`s from the platform quotes payload. Only quotes carrying a real
/// bid/ask or an event timestamp are emitted, so spot/mid-only payloads (e.g. offline caches or
/// test mocks) degrade cleanly while genuine live quotes drive the STALE_QUOTE, CROSSED_QUOTE
/// and EXCESSIVE_QUOTE_SPREAD gates.
pub fn parse_live_quotes(quotes: &BTreeMap<String, Value>) -> BTreeMap<String, LiveQuote> {
    let mut out = BTreeMap::new();
    for (sym, q) in quotes {
        let bid_price = quote_decimal_field(q, &["bid", "bid_price"]);
        let ask_price = quote_decimal_field(q, &["ask", "ask_price"]);
        let timestamp_utc = [
            "as_of_utc",
            "timestamp_utc",
            "event_timestamp_utc",
            "quote_timestamp_utc",
        ]
            .iter()
            .find_map(|k| q.get(*k).and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if bid_price.is_none() && ask_price.is_none() && timestamp_utc.is_none() {
            continue;
        }
        let key = canonicalize_symbol(sym);
        if key.is_empty() {
            continue;
        }
        out.insert(
            key.clone(),
            LiveQuote {
                symbol: key,
                bid_price,
                ask_price,
                last_price: quote_decimal_field(q, &["price", "last_price", "last"]),
                timestamp_utc,
            },
        );
    }
    out
}

fn curated_fallback_watchlist(template_slug: &str) -> &'static [&'static str] {
    let slug = template_slug.trim().to_ascii_lowercase();
    if slug.contains("value") {
        &[
            "SPY", "MSFT", "AAPL", "BRK.B", "V", "MA", "COST", "JNJ", "PG", "UNH", "NVDA",
        ]
    } else if slug.contains("short-term") {
        &[
            "SPY", "QQQ", "SOXL", "SOXS", "TQQQ", "SQQQ", "NVDA", "AMD", "AVGO", "TSLA", "META",
            "MSFT",
        ]
    } else if slug.contains("tactical") {
        &[
            "SPY", "QQQ", "NVDA", "MSFT", "AAPL", "AMZN", "META", "AVGO", "AMD", "BRK.B",
        ]
    } else {
        &[
            "MSFT", "AAPL", "BRK.B", "NVDA", "AMZN", "META", "V", "COST", "UNH", "SPY",
        ]
    }
}

fn subscription_pack_id(err: &QuantVibeClientError) -> Option<String> {
    match err {
        QuantVibeClientError::SubscriptionRequired(info) => Some(info.pack_id.clone()),
        _ => None,
    }
}

fn compute_close_realized_pnl(fill: &BrokerFill, avg_cost: FixedDecimal) -> FixedDecimal {
    if !avg_cost.is_positive() || !fill.quantity.is_positive() || !fill.fill_price.is_positive() {
        return FixedDecimal::ZERO;
    }
    let mult = fill.asset_type.contract_multiplier();
    let delta = match fill.side {
        OrderSide::Sell => fill.fill_price.checked_sub(avg_cost),
        OrderSide::Buy => avg_cost.checked_sub(fill.fill_price),
    };
    delta
        .and_then(|d| d.checked_mul(fill.quantity))
        .and_then(|v| v.checked_mul(mult))
        .and_then(|v| v.checked_sub(fill.fee))
        .unwrap_or(FixedDecimal::ZERO)
}

fn sanitize_run_analysis_floats(analysis: &mut crate::wire::AutoTradeRunAnalysisProto) {
    if let Some(ref mut cd) = analysis.capital_deployment {
        if !cd.equity_nav.is_finite() {
            cd.equity_nav = 0.0;
        }
        if !cd.cash_available.is_finite() {
            cd.cash_available = 0.0;
        }
        if !cd.invested_pct.is_finite() {
            cd.invested_pct = 0.0;
        }
        if !cd.cash_pct.is_finite() {
            cd.cash_pct = 100.0;
        }
    }
    for inv in &mut analysis.reviewed_investments {
        if inv.spot_price.is_some_and(|v| !v.is_finite()) {
            inv.spot_price = None;
        }
        if inv.target_price.is_some_and(|v| !v.is_finite()) {
            inv.target_price = None;
        }
        if inv.stop_price.is_some_and(|v| !v.is_finite()) {
            inv.stop_price = None;
        }
        if inv.strike.is_some_and(|v| !v.is_finite()) {
            inv.strike = None;
        }
    }
}

fn build_stand_pat_baseline_cited_metrics(
    packs: &[GroundTruthPackProto],
) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    let single = packs.len() == 1;
    let has_platform = packs.iter().any(|p| {
        let id = p.snapshot_id.trim();
        !id.is_empty() && !crate::adapters::is_synthetic_ground_truth_snapshot_id(id)
    });
    for pack in packs
        .iter()
        .filter(|p| {
            if has_platform {
                let id = p.snapshot_id.trim();
                !id.is_empty() && !crate::adapters::is_synthetic_ground_truth_snapshot_id(id)
            } else {
                true
            }
        })
        .take(5)
    {
        let sym = canonicalize_symbol(&pack.symbol);
        if sym.is_empty() {
            continue;
        }
        if let Some(spot) = pack
            .spot_fixed()
            .map(|d| d.to_f64())
            .filter(|v| v.is_finite() && *v > 0.0)
        {
            if single {
                out.insert("spot_price".to_string(), spot);
            } else {
                out.insert(format!("{sym}.spot_price"), spot);
            }
        } else if let Some((mk, &mv)) = pack
            .numeric_ground_truth
            .iter()
            .find(|(k, v)| {
                v.is_finite()
                    && !k.contains('.')
                    && !matches!(
                        k.as_str(),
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
            })
            .or_else(|| {
                pack.numeric_ground_truth
                    .iter()
                    .find(|(_, v)| v.is_finite())
            })
        {
            if single {
                out.insert(mk.clone(), mv);
            } else {
                out.insert(format!("{sym}.{mk}"), mv);
            }
        }
    }
    out
}

fn push_discovered_candidate(out: &mut Vec<String>, raw: &str) {
    if out.len() >= 25 {
        return;
    }
    if let Some(sym) = is_candidate_ticker(raw) {
        if !out.contains(&sym) {
            out.push(sym);
        }
    }
}

fn collect_discovered_from_value(val: &Value, out: &mut Vec<String>, depth: usize) {
    if depth > 4 || out.len() >= 25 {
        return;
    }
    match val {
        Value::Array(arr) => {
            for item in arr {
                if out.len() >= 25 {
                    break;
                }
                if let Some(s) = item.as_str() {
                    push_discovered_candidate(out, s);
                } else if let Some(obj) = item.as_object() {
                    for key in ["symbol", "ticker", "underlying_symbol"] {
                        if let Some(s) = obj.get(key).and_then(Value::as_str) {
                            push_discovered_candidate(out, s);
                            break;
                        }
                    }
                }
            }
        }
        Value::Object(map) => {
            for key in [
                "opportunities",
                "results",
                "items",
                "symbols",
                "candidates",
                "top_candidates",
                "picks",
                "watchlist",
                "cards",
                "desk_cards",
                "tickers",
                "recommendations",
                "vos1",
                "tos1",
                "value_candidates",
                "tactical_candidates",
                "data",
            ] {
                if let Some(sub) = map.get(key) {
                    collect_discovered_from_value(sub, out, depth + 1);
                }
            }
            // Fallback for object-keyed maps like `{ "MSFT": { ... }, "BRK.B": { ... } }`
            if out.is_empty() && depth <= 2 {
                for (k, v) in map {
                    if v.is_object() {
                        push_discovered_candidate(out, k);
                    }
                }
            }
        }
        _ => {}
    }
}

fn default_discovery_strategy_for_template(slug: &str) -> &'static str {
    let lower = slug.trim().to_ascii_lowercase();
    if lower.contains("short-term") || lower.contains("short_term") || lower.contains("alpha") {
        "short_term_alpha"
    } else if lower.contains("momentum") {
        "momentum"
    } else if lower.contains("catalyst") {
        "catalyst"
    } else if lower.contains("tactical") {
        "tactical"
    } else if lower.contains("value") || lower.contains("berkshire") {
        "value"
    } else if lower.contains("etf") || lower.contains("rotation") {
        "etf_rotation"
    } else {
        "all"
    }
}

fn extract_discovered_symbols(val: &Value) -> Vec<String> {
    let mut out = Vec::new();
    collect_discovered_from_value(val, &mut out, 0);
    out
}

/// Helper to construct a clean `OrderIntent` list check for callers.
pub fn count_valid_orders(orders: &[OrderIntent]) -> usize {
    orders.iter().filter(|o| o.quantity > FixedDecimal::ZERO).count()
}

pub(crate) fn is_candidate_ticker(raw: &str) -> Option<String> {
    let up = canonicalize_symbol(raw);
    if up.is_empty() || up == "ACCOUNT" || up.len() > 21 || up.contains('_') {
        return None;
    }
    if crate::broker::alpaca::parse_occ_option_symbol_full(&up).is_some()
        || crate::symbols::parse_us_share_class(&up).is_some()
    {
        return Some(up);
    }
    if let Some((base, suffix)) = up.split_once(['-', '.']) {
        let valid_base = !base.is_empty()
            && base.len() <= 6
            && base
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
        let valid_suffix = !suffix.is_empty()
            && suffix.len() <= 5
            && suffix
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
        return (valid_base && valid_suffix).then_some(up);
    }
    let valid_plain = up.len() <= 5
        && up.as_bytes()[0].is_ascii_uppercase()
        && up
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit());
    valid_plain.then_some(up)
}

fn collect_decision_symbols(decision: &crate::adapters::AdapterDecision) -> BTreeSet<String> {
    let mut syms = BTreeSet::new();
    for ord in &decision.orders {
        if let Some(s) = is_candidate_ticker(&ord.symbol) {
            syms.insert(s);
        }
    }
    for inv in &decision.run_analysis.reviewed_investments {
        if let Some(s) = is_candidate_ticker(&inv.symbol) {
            syms.insert(s);
        }
    }
    for key in decision.cited_metrics.keys() {
        if let Some((sym, metric)) = split_cited_metric_key(key) {
            if !metric.trim().is_empty() {
                if let Some(s) = is_candidate_ticker(&sym) {
                    syms.insert(s);
                }
            }
        }
    }
    syms
}

fn ordered_ground_truth_packs(
    ground_truth: &BTreeMap<String, GroundTruthPackProto>,
    primary_snapshot_id: &str,
) -> Vec<GroundTruthPackProto> {
    let mut out = Vec::with_capacity(ground_truth.len());
    let clean_primary = primary_snapshot_id.trim();
    if !clean_primary.is_empty() {
        for pack in ground_truth.values() {
            if pack.snapshot_id == clean_primary {
                out.push(pack.clone());
            }
        }
    }
    for pack in ground_truth.values() {
        if clean_primary.is_empty() || pack.snapshot_id != clean_primary {
            out.push(pack.clone());
        }
    }
    out
}

const MAX_HYDRATED_OPTION_CHAINS: usize = 5;
const MAX_OPTION_CHAIN_FETCH_ATTEMPTS: usize = 8;
const MIN_OPTION_HYDRATE_DTE: i64 = 1;
const MAX_OPTION_HYDRATE_DTE: i64 = 35;
const MAX_OPTION_HYDRATE_SPREAD_PCT: f64 = 0.10;
const MAX_HYDRATED_CONTRACTS_PER_SIDE: usize = 4;

/// Returns `true` when an option chain or contract `pricing_source` represents a theoretical /
/// synthetic model estimate (e.g. `black_scholes_real_vol(...)`) rather than live tradable
/// exchange bid/ask quotes. Synthetic chains MUST NEVER be hydrated for live/paper execution.
pub fn is_synthetic_option_pricing_source(src: &str) -> bool {
    let lower = src.trim().to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower.contains("black_scholes")
        || lower.contains("black-scholes")
        || lower.contains("bsm")
        || lower.contains("synthetic")
        || lower.contains("theoretical")
        || lower.contains("no_listed_options")
        || lower == "unavailable"
        || lower == "error"
}
const MIN_STALE_ENTRY_AGE_SECS: u64 = 1_200;

fn is_option_chain_eligible_underlying(sym: &str) -> bool {
    let up = canonicalize_symbol(sym);
    if up.is_empty() || up.len() > 8 {
        return false;
    }
    if parse_occ_option_symbol_full(&up).is_some() {
        return false;
    }
    if up.contains('/')
        || up.ends_with("-USD")
        || up.ends_with("-USDT")
        || up.ends_with("-USDC")
    {
        return false;
    }
    true
}

fn is_high_beta_or_leveraged_etf_symbol(sym: &str) -> bool {
    matches!(
        sym,
        "SOXL"
            | "SOXS"
            | "TQQQ"
            | "SQQQ"
            | "NVDL"
            | "NVDX"
            | "MUU"
            | "UPRO"
            | "SPXU"
            | "LABU"
            | "LABD"
            | "NVDA"
            | "AMD"
            | "TSLA"
            | "PLTR"
            | "MSTR"
            | "COIN"
            | "QQQ"
            | "SPY"
            | "IWM"
            | "SMH"
            | "META"
            | "AMZN"
            | "AVGO"
            | "MU"
            | "ARM"
            | "SMCI"
            | "MRVL"
            | "NFLX"
            | "CRWD"
            | "PANW"
            | "APP"
    )
}

/// Selects up to `max_candidates` optionable equity/ETF underlying symbols to pre-hydrate
/// option chains for: prioritizes user-assigned `watched_symbols` first, then ranks remaining
/// discovered/universe symbols favoring high-beta, momentum, catalyst, and leveraged/inverse ETF
/// setups while preserving original discovery rank as tie-breaker.
pub fn select_option_chain_candidates(
    watched_symbols: &[String],
    symbols: &[String],
    discovery_meta: &BTreeMap<String, (String, String)>,
    ground_truth: &BTreeMap<String, GroundTruthPackProto>,
    max_candidates: usize,
) -> Vec<String> {
    if max_candidates == 0 {
        return Vec::new();
    }
    let mut out: Vec<String> = Vec::with_capacity(max_candidates);
    let mut seen: BTreeSet<String> = BTreeSet::new();

    for raw in watched_symbols {
        let sym = canonicalize_symbol(raw);
        if is_option_chain_eligible_underlying(&sym) && seen.insert(sym.clone()) {
            out.push(sym);
            if out.len() >= max_candidates {
                return out;
            }
        }
    }

    let mut scored: Vec<(i32, usize, String)> = Vec::new();
    for (idx, raw) in symbols.iter().enumerate() {
        let sym = canonicalize_symbol(raw);
        if !is_option_chain_eligible_underlying(&sym) || seen.contains(&sym) {
            continue;
        }
        let mut score: i32 = 0;
        if let Some((bucket, summary)) = discovery_meta.get(&sym) {
            score += 50;
            let text = format!("{bucket} {summary}").to_ascii_lowercase();
            if [
                "momentum",
                "alpha",
                "high-beta",
                "high_beta",
                "leveraged",
                "inverse",
                "etf",
                "catalyst",
                "breakout",
                "semi",
            ]
            .iter()
            .any(|kw| text.contains(kw))
            {
                score += 30;
            }
        }
        if is_high_beta_or_leveraged_etf_symbol(&sym) {
            score += 35;
        }
        if let Some(pack) = ground_truth.get(&sym) {
            let high_vol = pack.numeric_ground_truth.iter().any(|(k, &v)| {
                if !v.is_finite() {
                    return false;
                }
                let kl = k.to_ascii_lowercase();
                ((kl.contains("atr_pct") || kl.contains("atr_14_pct")) && v >= 2.0)
                    || (kl == "beta" && v >= 1.3)
                    || (kl.contains("realized_vol") && v >= 0.35)
            });
            if high_vol {
                score += 25;
            }
        }
        scored.push((score, idx, sym));
    }

    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    for (_, _, sym) in scored {
        if seen.insert(sym.clone()) {
            out.push(sym);
            if out.len() >= max_candidates {
                break;
            }
        }
    }
    out
}

fn json_finite_f64(val: Option<&Value>) -> Option<f64> {
    let v = val?;
    let f = match v {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    f.is_finite().then_some(f)
}

fn json_u64(val: Option<&Value>) -> Option<u64> {
    let v = val?;
    match v {
        Value::Number(n) => n.as_u64().or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite() && *f >= 0.0)
                .map(|f| f.round() as u64)
        }),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn curate_option_side(
    mut contracts: Vec<HydratedOptionContract>,
    is_call: bool,
    spot: f64,
    cap: usize,
) -> Vec<HydratedOptionContract> {
    if contracts.is_empty() || cap == 0 {
        return Vec::new();
    }

    let otm_pct = |strike: f64| -> f64 {
        if spot <= 0.0 || !spot.is_finite() {
            0.0
        } else if is_call {
            (strike / spot) - 1.0
        } else {
            1.0 - (strike / spot)
        }
    };

    if spot > 0.0 && spot.is_finite() {
        let primary: Vec<HydratedOptionContract> = contracts
            .iter()
            .filter(|c| {
                let m = otm_pct(c.strike);
                (-0.03..=0.15).contains(&m)
            })
            .cloned()
            .collect();
        if !primary.is_empty() {
            contracts = primary;
        } else {
            let wider: Vec<HydratedOptionContract> = contracts
                .iter()
                .filter(|c| {
                    let m = otm_pct(c.strike);
                    (-0.12..=0.25).contains(&m)
                })
                .cloned()
                .collect();
            if !wider.is_empty() {
                contracts = wider;
            }
        }
    }

    contracts.sort_by(|a, b| {
        let score = |c: &HydratedOptionContract| -> f64 {
            let m = otm_pct(c.strike);
            // Prefer ATM to slight OTM (+2.5% sweet spot), penalize ITM slightly
            let moneyness_pen = (m - 0.025).abs() * 100.0 + if m < -0.005 { 3.0 } else { 0.0 };
            // Prefer liquid 7..=21 DTE swing window
            let dte_pen = if (7..=21).contains(&c.dte) {
                0.0
            } else if c.dte < 7 {
                (7 - c.dte) as f64 * 0.25
            } else {
                (c.dte - 21) as f64 * 0.15
            };
            let spread_pen = match (c.bid, c.ask) {
                (Some(bid), Some(ask)) if bid > 0.0 && ask >= bid => {
                    ((ask - bid) / ((bid + ask) * 0.5)) * 20.0
                }
                _ => 0.0,
            };
            let liq_bonus =
                ((c.volume.unwrap_or(0) + c.open_interest.unwrap_or(0)) as f64).ln_1p() * 0.4;
            moneyness_pen + dte_pen + spread_pen - liq_bonus
        };
        score(a)
            .total_cmp(&score(b))
            .then_with(|| a.occ_symbol.cmp(&b.occ_symbol))
    });

    contracts.truncate(cap);
    contracts.sort_by(|a, b| {
        a.expiration
            .cmp(&b.expiration)
            .then_with(|| a.strike.total_cmp(&b.strike))
            .then_with(|| a.occ_symbol.cmp(&b.occ_symbol))
    });
    contracts
}

fn parse_option_contract_from_raw(
    item: &Value,
    canon_underlying: &str,
    today_et: NaiveDate,
    require_dte_spread_liquidity: bool,
) -> Option<HydratedOptionContract> {
    let obj = item.as_object()?;
    if obj.get("is_synthetic").and_then(Value::as_bool) == Some(true)
        || obj
            .get("pricing_source")
            .and_then(Value::as_str)
            .is_some_and(is_synthetic_option_pricing_source)
    {
        return None;
    }
    if require_dte_spread_liquidity
        && obj.get("is_0dte").and_then(Value::as_bool) == Some(true)
    {
        return None;
    }
    let raw_opt_type = obj
        .get("option_type")
        .or_else(|| obj.get("type"))
        .and_then(Value::as_str)?;
    let option_type = match raw_opt_type.trim().to_ascii_uppercase().as_str() {
        "C" | "CALL" => "CALL".to_string(),
        "P" | "PUT" => "PUT".to_string(),
        _ => return None,
    };
    let expiration = obj
        .get("expiration")
        .or_else(|| obj.get("expiration_date"))
        .and_then(Value::as_str)
        .map(str::trim)
        .and_then(|s| s.get(..10))
        .filter(|s| s.is_ascii())?
        .to_string();
    let exp_date = NaiveDate::parse_from_str(&expiration, "%Y-%m-%d").ok()?;
    let dte = (exp_date - today_et).num_days();
    if require_dte_spread_liquidity {
        if !(MIN_OPTION_HYDRATE_DTE..=MAX_OPTION_HYDRATE_DTE).contains(&dte) {
            return None;
        }
        if json_finite_f64(obj.get("dte")).is_some_and(|d| d < 0.5) {
            return None;
        }
    }

    let strike = json_finite_f64(obj.get("strike")).filter(|&k| k > 0.0)?;
    let bid_raw = json_finite_f64(obj.get("bid"));
    let ask_raw = json_finite_f64(obj.get("ask"));
    let mark_raw = json_finite_f64(obj.get("mark_price").or_else(|| obj.get("mark")));

    let (bid, ask, mark) = if require_dte_spread_liquidity {
        let (bid, ask, mid) = match (bid_raw, ask_raw) {
            (Some(b), Some(a)) if b > 0.0 && a >= b => {
                let mid = (b + a) * 0.5;
                if mid <= 0.0 || ((a - b) / mid) > MAX_OPTION_HYDRATE_SPREAD_PCT {
                    return None;
                }
                (Some(b), Some(a), mid)
            }
            _ => return None,
        };
        let mark = mark_raw
            .filter(|&m| m.is_finite() && m > 0.0 && ((m - mid).abs() / mid) <= 0.15)
            .unwrap_or(mid);
        if !mark.is_finite() || mark <= 0.0 {
            return None;
        }
        (bid, ask, mark)
    } else {
        let mid_opt = match (bid_raw, ask_raw) {
            (Some(b), Some(a)) if b > 0.0 && a >= b => Some((b + a) * 0.5),
            _ => None,
        };
        let mark = mark_raw
            .filter(|&m| m.is_finite() && m > 0.0)
            .or(mid_opt)
            .unwrap_or(0.0);
        (bid_raw, ask_raw, mark)
    };

    let volume = json_u64(obj.get("volume"));
    let open_interest = json_u64(obj.get("open_interest").or_else(|| obj.get("openInterest")));
    if require_dte_spread_liquidity && volume == Some(0) && open_interest == Some(0) {
        return None;
    }

    let expected_root = crate::risk::symbol_underlying_root(canon_underlying);
    let raw_provided_occ = obj
        .get("occ_symbol")
        .or_else(|| obj.get("contract_symbol"))
        .or_else(|| obj.get("contractSymbol"))
        .or_else(|| obj.get("symbol"))
        .and_then(Value::as_str)
        .map(canonicalize_symbol);
    let mut provided_occ = None;
    if let Some(cand) = raw_provided_occ {
        if let Some((root, ot, st, exp)) = parse_occ_option_symbol_full(&cand) {
            if crate::risk::symbol_underlying_root(&root) != expected_root {
                return None;
            }
            if ot == option_type && exp == expiration && (st.to_f64() - strike).abs() < 0.005 {
                provided_occ = Some(cand);
            }
        }
    }
    let occ_symbol = provided_occ
        .or_else(|| format_occ_option_symbol(canon_underlying, &expiration, &option_type, strike))?;

    let delta = json_finite_f64(obj.get("delta"));
    let iv = json_finite_f64(
        obj.get("iv")
            .or_else(|| obj.get("implied_volatility"))
            .or_else(|| obj.get("impliedVolatility")),
    )
    .filter(|&v| v >= 0.0);

    Some(HydratedOptionContract {
        quote_as_of_utc: item.get("quote_as_of_utc").and_then(Value::as_str).map(str::to_owned),
        occ_symbol,
        option_type,
        strike,
        expiration,
        dte,
        bid,
        ask,
        mark,
        delta,
        iv,
        volume,
        open_interest,
    })
}

pub(crate) fn extract_option_contracts_for_symbols(
    raw: &Value,
    underlying: &str,
    today_et: NaiveDate,
    occ_targets: &BTreeSet<String>,
) -> BTreeMap<String, HydratedOptionContract> {
    let mut out = BTreeMap::new();
    let canon_underlying = canonicalize_symbol(underlying);
    if canon_underlying.is_empty() || occ_targets.is_empty() {
        return out;
    }
    if raw
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "unavailable" | "error"))
    {
        return out;
    }
    let pricing_source = raw
        .get("pricing_source")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if raw.get("is_synthetic").and_then(Value::as_bool) == Some(true)
        || is_synthetic_option_pricing_source(pricing_source)
    {
        return out;
    }
    let Some(raw_contracts) = raw
        .get("contracts")
        .or_else(|| raw.get("options"))
        .or_else(|| raw.get("chain"))
        .and_then(Value::as_array)
    else {
        return out;
    };
    for item in raw_contracts {
        if let Some(contract) =
            parse_option_contract_from_raw(item, &canon_underlying, today_et, false)
        {
            if occ_targets.contains(&contract.occ_symbol) {
                out.entry(contract.occ_symbol.clone()).or_insert(contract);
            }
        }
    }
    out
}

/// Filters raw `/api/v1/platform/options/{symbol}/chain` JSON into a compact, curated
/// [`HydratedOptionChain`] containing strictly liquid `>= 1 DTE` (`1..=35` DTE, zero 0-DTE)
/// contracts (up to 4 ATM/near-OTM CALLs + 4 ATM/near-OTM PUTs) with canonical OCC symbols.
/// Computes the maximum single-contract option notional (in USD) affordable under the account's
/// cash and risk policy caps (`max_single_option_position_pct`, `max_options_allocation_pct`, and
/// `max_single_position_pct`). Returns `None` when options are uncapped or NAV is non-positive.
pub fn max_affordable_option_contract_notional(
    account: &AccountSnapshot,
    policy: &RiskPolicy,
) -> Option<f64> {
    if !policy.allow_options {
        return None;
    }
    let nav = account.equity_nav.to_f64();
    if !nav.is_finite() || nav <= 0.0 {
        return Some(0.0);
    }
    let mut cap = f64::INFINITY;
    if !policy.allow_margin {
        let cash = account.cash.to_f64();
        if !cash.is_finite() || cash <= 0.0 {
            return Some(0.0);
        }
        cap = cap.min(cash);
        if let Some(nmbp) = account.non_marginable_buying_power {
            let nm = nmbp.to_f64();
            if !nm.is_finite() || nm <= 0.0 {
                return Some(0.0);
            }
            cap = cap.min(nm);
        }
    }
    let bp = account.buying_power.to_f64();
    if !bp.is_finite() || bp <= 0.0 {
        return Some(0.0);
    }
    cap = cap.min(bp);
    if let Some(max_ord) = policy.max_order_notional_usd {
        let v = max_ord.to_f64();
        if !v.is_finite() || v <= 0.0 {
            return Some(0.0);
        }
        cap = cap.min(v);
    }
    if let Some(single_opt_pct) = policy.max_single_option_position_pct {
        let v = single_opt_pct.to_f64();
        if !v.is_finite() || v <= 0.0 {
            return Some(0.0);
        }
        cap = cap.min(nav * v);
    }
    let total_opt_pct = policy.max_options_allocation_pct.to_f64();
    if !total_opt_pct.is_finite() || total_opt_pct <= 0.0 {
        return Some(0.0);
    }
    let existing_opt_mv: f64 = account
        .positions
        .iter()
        .filter(|p| p.asset_type == AssetType::Option && !p.quantity.is_zero())
        .map(|p| p.market_value.to_f64().abs())
        .sum();
    let remaining_opt_budget = (nav * total_opt_pct - existing_opt_mv).max(0.0);
    cap = cap.min(remaining_opt_budget);
    let single_pos_pct = policy.max_single_position_pct.to_f64();
    if !single_pos_pct.is_finite() || single_pos_pct <= 0.0 {
        return Some(0.0);
    }
    cap = cap.min(nav * single_pos_pct);
    if let Some(cap_res) =
        crate::risk::compute_invested_capital_cap_state(policy, account, &[], &BTreeMap::new())
    {
        match cap_res {
            Ok(st) => {
                cap = cap.min(st.remaining_investable_headroom_usd.to_f64().max(0.0));
            }
            Err(_) => return Some(0.0),
        }
    }
    if cap.is_finite() {
        Some(cap.max(0.0))
    } else {
        None
    }
}

pub fn filter_and_curate_option_chain(
    raw: &Value,
    underlying: &str,
    fallback_spot: Option<f64>,
    today_et: NaiveDate,
) -> Option<HydratedOptionChain> {
    filter_and_curate_option_chain_with_budget(raw, underlying, fallback_spot, today_et, None)
}

pub fn filter_and_curate_option_chain_with_budget(
    raw: &Value,
    underlying: &str,
    fallback_spot: Option<f64>,
    today_et: NaiveDate,
    max_contract_notional: Option<f64>,
) -> Option<HydratedOptionChain> {
    filter_and_curate_option_chain_inner(
        raw,
        underlying,
        fallback_spot,
        today_et,
        max_contract_notional,
        None,
        None,
    )
}

pub(crate) fn filter_and_curate_option_chain_inner(
    raw: &Value,
    underlying: &str,
    fallback_spot: Option<f64>,
    today_et: NaiveDate,
    max_contract_notional: Option<f64>,
    freshness: Option<(DateTime<Utc>, i64)>,
    held_occ_for_sym: Option<&BTreeSet<String>>,
) -> Option<HydratedOptionChain> {
    let canon_underlying = canonicalize_symbol(underlying);
    if canon_underlying.is_empty() {
        return None;
    }
    if raw
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "unavailable" | "error"))
    {
        return None;
    }
    let raw_contracts = raw
        .get("contracts")
        .or_else(|| raw.get("options"))
        .or_else(|| raw.get("chain"))
        .and_then(Value::as_array)?;
    if raw_contracts.is_empty() {
        return None;
    }

    let spot_price = json_finite_f64(raw.get("spot_price").or_else(|| raw.get("underlying_price")))
        .filter(|&p| p > 0.0)
        .or_else(|| fallback_spot.filter(|&p| p.is_finite() && p > 0.0))
        .unwrap_or(0.0);
    let as_of_utc = raw
        .get("as_of_utc")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if let Some((now_utc, max_age_secs)) = freshness {
        if !quote_time_is_fresh(&as_of_utc, now_utc, max_age_secs) {
            tracing::debug!(
                symbol = %canon_underlying,
                as_of_utc = %as_of_utc,
                max_age_secs,
                "rejecting stale or future-timestamped option chain"
            );
            return None;
        }
    }
    let pricing_source = raw
        .get("pricing_source")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    // Fail closed on synthetic / Black-Scholes theoretical option chains: paper/live brokers fill
    // on real OPRA bid/ask quotes, where synthetic real-vol marks can sit 25-40% above live bids.
    if raw.get("is_synthetic").and_then(Value::as_bool) == Some(true)
        || is_synthetic_option_pricing_source(&pricing_source)
    {
        return None;
    }

    let mut calls: Vec<HydratedOptionContract> = Vec::new();
    let mut puts: Vec<HydratedOptionContract> = Vec::new();
    let mut seen_occ: BTreeSet<String> = BTreeSet::new();
    let allow_new_entries = max_contract_notional.is_none_or(|m| m > 0.0);

    if allow_new_entries {
        for item in raw_contracts {
            if let Some((received, max_age)) = freshness {
                if !item.get("quote_as_of_utc").and_then(Value::as_str)
                    .is_some_and(|ts| quote_time_is_fresh(ts, received, max_age))
                {
                    continue;
                }
            }
            let Some(contract) =
                parse_option_contract_from_raw(item, &canon_underlying, today_et, true)
            else {
                continue;
            };
            if let Some(max_notional) = max_contract_notional {
                let ask_or_mark = contract
                    .ask
                    .filter(|&a| a.is_finite() && a > 0.0)
                    .unwrap_or(contract.mark);
                if !ask_or_mark.is_finite() || ask_or_mark * 100.0 > max_notional + 1e-6 {
                    continue;
                }
            }
            if !seen_occ.insert(contract.occ_symbol.clone()) {
                continue;
            }
            if contract.option_type == "CALL" {
                calls.push(contract);
            } else {
                puts.push(contract);
            }
        }
    }

    let mut curated_calls =
        curate_option_side(calls, true, spot_price, MAX_HYDRATED_CONTRACTS_PER_SIDE);
    let mut curated_puts =
        curate_option_side(puts, false, spot_price, MAX_HYDRATED_CONTRACTS_PER_SIDE);

    if let Some(held_targets) = held_occ_for_sym.filter(|s| !s.is_empty()) {
        let held_map =
            extract_option_contracts_for_symbols(raw, &canon_underlying, today_et, held_targets);
        for (occ, contract) in held_map {
            if contract.option_type == "CALL" {
                if !curated_calls.iter().any(|c| c.occ_symbol == occ) {
                    curated_calls.push(contract);
                }
            } else if !curated_puts.iter().any(|c| c.occ_symbol == occ) {
                curated_puts.push(contract);
            }
        }
    }

    if curated_calls.is_empty() && curated_puts.is_empty() {
        return None;
    }

    Some(HydratedOptionChain {
        underlying: canon_underlying,
        spot_price,
        as_of_utc,
        pricing_source,
        calls: curated_calls,
        puts: curated_puts,
    })
}

#[allow(clippy::too_many_arguments)]
async fn hydrate_option_chains(
    client: &QuantVibeClient,
    watched_symbols: &[String],
    symbols: &[String],
    discovery_meta: &BTreeMap<String, (String, String)>,
    quotes: &BTreeMap<String, Value>,
    ground_truth: &mut BTreeMap<String, GroundTruthPackProto>,
    positions: &[crate::risk::PositionSnapshot],
    subscription_warnings: &mut Vec<String>,
    platform_unreachable: &mut bool,
    max_contract_notional: Option<f64>,
    max_quote_age_secs: i64,
) -> BTreeMap<String, HydratedOptionChain> {
    let mut held_occ_by_underlying: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for pos in positions {
        if pos.asset_type == AssetType::Option && !pos.quantity.is_zero() {
            let occ = canonicalize_symbol(&pos.symbol);
            if !occ.is_empty() {
                let root = crate::risk::symbol_underlying_root(&occ);
                if !root.is_empty() {
                    held_occ_by_underlying.entry(root).or_default().insert(occ);
                }
            }
        }
    }
    let zero_budget = max_contract_notional.is_some_and(|c| c <= 0.0);
    if zero_budget && held_occ_by_underlying.is_empty() {
        return BTreeMap::new();
    }

    let mut candidates: Vec<String> = Vec::new();
    for root in held_occ_by_underlying.keys() {
        if !candidates.contains(root) {
            candidates.push(root.clone());
        }
    }
    if !zero_budget {
        for sym in select_option_chain_candidates(
            watched_symbols,
            symbols,
            discovery_meta,
            ground_truth,
            MAX_OPTION_CHAIN_FETCH_ATTEMPTS,
        ) {
            if !candidates.contains(&sym) {
                candidates.push(sym);
            }
        }
    }

    let mut hydrated: BTreeMap<String, HydratedOptionChain> = BTreeMap::new();
    let max_total_chains = MAX_HYDRATED_OPTION_CHAINS.max(held_occ_by_underlying.len());

    for sym in candidates {
        let held_for_sym = held_occ_by_underlying.get(&sym);
        let is_held_underlying = held_for_sym.is_some();
        if *platform_unreachable || (!is_held_underlying && hydrated.len() >= max_total_chains) {
            continue;
        }
        let fallback_spot = ground_truth
            .get(&sym)
            .and_then(GroundTruthPackProto::spot_fixed)
            .map(FixedDecimal::to_f64)
            .or_else(|| {
                quotes
                    .get(&sym)
                    .and_then(crate::adapters::extract_quote_price)
                    .map(FixedDecimal::to_f64)
            });

        match client.get_options_chain(&sym, None).await {
            Ok(raw) => {
                // A chain stamped while the request was in flight must be compared at receipt.
                let now_utc = Utc::now();
                let today_et = now_utc.with_timezone(&New_York).date_naive();
                let expires_at_utc = (now_utc + chrono::Duration::minutes(15)).to_rfc3339();
                if let Some(chain) = filter_and_curate_option_chain_inner(
                    &raw,
                    &sym,
                    fallback_spot,
                    today_et,
                    max_contract_notional,
                    Some((now_utc, max_quote_age_secs)),
                    held_for_sym,
                ) {
                    let all_contracts: Vec<HydratedOptionContract> =
                        chain.all_contracts().cloned().collect();
                    if let Some(pack) = ground_truth.get_mut(&sym) {
                        pack.hydrated_options = all_contracts;
                    } else if chain.spot_price.is_finite() && chain.spot_price > 0.0 {
                        if let Ok(spot_dec) = DecimalValue::from_f64_checked(chain.spot_price) {
                            let mut numeric = BTreeMap::new();
                            numeric.insert("spot_price".to_string(), chain.spot_price);
                            ground_truth.insert(
                                sym.clone(),
                                GroundTruthPackProto {
                                    snapshot_id: format!(
                                        "opt-chain-{sym}-{}",
                                        now_utc.timestamp()
                                    ),
                                    symbol: sym.clone(),
                                    as_of_utc: chain.as_of_utc.clone(),
                                    snapshot_sha256: String::new(),
                                    spot_price: Some(spot_dec),
                                    numeric_ground_truth: numeric,
                                    decision_card_json: String::new(),
                                    expires_at_utc: expires_at_utc.clone(),
                                    hydrated_options: all_contracts,
                                },
                            );
                        }
                    }
                    hydrated.insert(sym, chain);
                } else {
                    tracing::debug!(
                        symbol = %sym,
                        "options chain returned no liquid >= 1 DTE contracts (or failed freshness); skipping symbol"
                    );
                }
            }
            Err(err) => {
                if record_subscription_warning(subscription_warnings, &err) {
                    tracing::info!(
                        symbol = %sym,
                        "options chain endpoint requires QuantVibe Intel subscription (HTTP 402); skipping remaining option pre-hydration"
                    );
                    break;
                } else if is_platform_unreachable(&err) {
                    *platform_unreachable = true;
                    tracing::warn!(
                        symbol = %sym,
                        error = %err,
                        "QuantVibe platform unreachable during options pre-hydration; continuing standalone"
                    );
                    break;
                } else {
                    tracing::debug!(
                        symbol = %sym,
                        error = %err,
                        "options chain unavailable for symbol; skipping gracefully"
                    );
                }
            }
        }
    }

    if !hydrated.is_empty() {
        let total_contracts: usize = hydrated
            .values()
            .map(|c| c.calls.len() + c.puts.len())
            .sum();
        tracing::info!(
            symbols = ?hydrated.keys().collect::<Vec<_>>(),
            total_contracts,
            "pre-hydrated liquid >= 1 DTE option chains for cycle context and Dexter grounding"
        );
    }
    hydrated
}

/// Minimum unfilled resting age (seconds) before a plain opening entry LIMIT order is deemed stale
/// (`max(interval_seconds * 2, 1200)`).
pub fn stale_entry_threshold_seconds(interval_seconds: u64) -> i64 {
    interval_seconds
        .saturating_mul(2)
        .max(MIN_STALE_ENTRY_AGE_SECS)
        .min(i64::MAX as u64) as i64
}

/// Deterministically identifies stale, 100%-unfilled, agent-owned OPENING entry LIMIT orders
/// that should be cancelled to free tied-up buying power during an active market session.
///
/// Strict safety invariants (NEVER cancelled):
/// - Any protective exit order (`exit_*`, `tracked_exit_order_ids`, `order_class=oco|oto`,
///   `parent_order_id.is_some()`, `status=held`, `OrderType::Stop|StopLimit`, or `stop_price.is_some()`)
/// - Any closing / risk-reducing order (`SELL` when holding long `qty > 0`, or `BUY` when holding short `qty < 0`)
/// - Any foreign / human-manual order (not prefixed by `agent_order_prefix` and not in `tracked_entry_order_ids`)
/// - Any partially-filled order (`filled_quantity > 0`)
/// - Any order younger than `max(interval_seconds * 2, 1200)` seconds or missing `submitted_at_utc`
/// - Any order during `Closed`/`MaintenanceBreak`, or any GTC / option order outside `Regular` hours
#[allow(clippy::too_many_arguments)]
pub fn select_stale_opening_entry_orders<'a>(
    open_orders: &'a [OpenOrder],
    snapshot: &AccountSnapshot,
    risk_policy: &RiskPolicy,
    agent_order_prefix: &str,
    tracked_entry_order_ids: &HashSet<String>,
    tracked_exit_order_ids: &HashSet<String>,
    managed_set: Option<&BTreeSet<String>>,
    active_session: MarketSession,
    interval_seconds: u64,
    now_utc: DateTime<Utc>,
) -> Vec<(&'a OpenOrder, i64)> {
    if matches!(
        active_session,
        MarketSession::Closed | MarketSession::MaintenanceBreak
    ) {
        return Vec::new();
    }

    let threshold_secs = stale_entry_threshold_seconds(interval_seconds);
    let mut held_qty_by_sym: BTreeMap<String, FixedDecimal> = BTreeMap::new();
    for pos in &snapshot.positions {
        let sym = canonicalize_symbol(&pos.symbol);
        if sym.is_empty() {
            continue;
        }
        let cur = held_qty_by_sym
            .get(&sym)
            .copied()
            .unwrap_or(FixedDecimal::ZERO);
        if let Ok(sum) = cur.checked_add(pos.quantity) {
            held_qty_by_sym.insert(sym, sum);
        }
    }

    let mut stale: Vec<(&'a OpenOrder, i64)> = Vec::new();
    for open in open_orders {
        let sym = canonicalize_symbol(&open.symbol);
        if sym.is_empty() {
            continue;
        }
        if managed_set.is_some_and(|allowed| !allowed.contains(&sym)) {
            continue;
        }

        // Only active, top-level, 100%-unfilled LIMIT orders (never `held` bracket child legs,
        // never partially filled entries, never stop / stop-limit / market orders).
        let status_lower = open.status.trim().to_ascii_lowercase();
        if !matches!(
            status_lower.as_str(),
            "new" | "accepted" | "open" | "pending_new" | "accepted_for_bidding"
        ) {
            continue;
        }
        if !open.filled_quantity.is_zero() || !open.remaining_quantity.is_positive() {
            continue;
        }
        if open.order_type != OrderType::Limit || open.stop_price.is_some() {
            continue;
        }
        if open
            .parent_order_id
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty())
        {
            continue;
        }

        // Never touch exit orders, OCO/OTO protective structures, or foreign/manual orders (P0-1).
        if open
            .client_order_id
            .trim()
            .to_ascii_lowercase()
            .starts_with("exit_")
            || tracked_exit_order_ids.contains(&open.broker_order_ref)
        {
            continue;
        }
        let class_lower = open
            .order_class
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !matches!(class_lower.as_str(), "" | "simple" | "bracket") {
            continue;
        }
        let is_agent_entry = (!agent_order_prefix.is_empty()
            && open.client_order_id.starts_with(agent_order_prefix))
            || tracked_entry_order_ids.contains(&open.broker_order_ref);
        if !is_agent_entry {
            continue;
        }

        // Session eligibility: GTC orders and options only trade during Regular hours.
        let tif_lower = open
            .time_in_force
            .as_deref()
            .unwrap_or("day")
            .trim()
            .to_ascii_lowercase();
        if active_session != MarketSession::Regular
            && (!risk_policy.allow_extended_hours
                || open.asset_type == AssetType::Option
                || tif_lower != "day")
        {
            continue;
        }

        // Strictly OPENING entries only — NEVER closing/protective orders for existing positions!
        let held_qty = held_qty_by_sym
            .get(&sym)
            .copied()
            .unwrap_or(FixedDecimal::ZERO);
        match open.side {
            OrderSide::Buy => {
                if held_qty.is_negative() {
                    continue;
                }
            }
            OrderSide::Sell => {
                if held_qty.is_positive()
                    || open.asset_type == AssetType::Option
                    || !risk_policy.allow_short
                {
                    continue;
                }
            }
        }

        let Some(sub_raw) = open
            .submitted_at_utc
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Ok(submitted_at) = DateTime::parse_from_rfc3339(sub_raw) else {
            continue;
        };
        let age_secs = now_utc
            .signed_duration_since(submitted_at.with_timezone(&Utc))
            .num_seconds();
        if age_secs >= threshold_secs {
            stale.push((open, age_secs));
        }
    }

    stale
}

#[allow(clippy::too_many_arguments)]
async fn cleanup_stale_opening_entry_orders(
    broker: &dyn Broker,
    risk_policy: &RiskPolicy,
    pre_snapshot: &mut AccountSnapshot,
    open_orders: &mut Vec<OpenOrder>,
    runtime_state: &mut AgentRuntimeState,
    agent_order_prefix: &str,
    managed_set: Option<&BTreeSet<String>>,
    active_session: MarketSession,
    interval_seconds: u64,
    now_utc: DateTime<Utc>,
    dry_run: bool,
) -> (usize, BTreeSet<String>) {
    if open_orders.is_empty() {
        return (0, BTreeSet::new());
    }
    let (tracked_exit_order_ids, mut tracked_entry_order_ids) = order_context::tracked(runtime_state);
    for (ord_id, rec) in &runtime_state.pending_orders {
        if !rec.completed
            && !ord_id.trim().is_empty()
            && !rec.client_order_id.trim().to_ascii_lowercase().starts_with("exit_")
            && !tracked_exit_order_ids.contains(ord_id)
        {
            tracked_entry_order_ids.insert(ord_id.clone());
        }
    }

    struct StaleEntryCandidate {
        broker_order_ref: String,
        symbol: String,
        side: OrderSide,
        qty: FixedDecimal,
        limit_price: Option<FixedDecimal>,
        time_in_force: Option<String>,
        age_secs: i64,
    }

    let threshold_secs = stale_entry_threshold_seconds(interval_seconds);
    let stale_candidates: Vec<StaleEntryCandidate> =
        select_stale_opening_entry_orders(
            open_orders,
            pre_snapshot,
            risk_policy,
            agent_order_prefix,
            &tracked_entry_order_ids,
            &tracked_exit_order_ids,
            managed_set,
            active_session,
            interval_seconds,
            now_utc,
        )
        .into_iter()
        .map(|(o, age)| StaleEntryCandidate {
            broker_order_ref: o.broker_order_ref.clone(),
            symbol: canonicalize_symbol(&o.symbol),
            side: o.side,
            qty: o.remaining_quantity,
            limit_price: o.limit_price,
            time_in_force: o.time_in_force.clone(),
            age_secs: age,
        })
        .collect();

    if stale_candidates.is_empty() {
        return (0, BTreeSet::new());
    }

    if dry_run {
        for cand in &stale_candidates {
            tracing::info!(
                symbol = %cand.symbol,
                broker_order_ref = %cand.broker_order_ref,
                side = %cand.side.as_wire_str(),
                qty = %cand.qty,
                limit_price = ?cand.limit_price,
                time_in_force = ?cand.time_in_force,
                age_secs = cand.age_secs,
                threshold_secs,
                "dry-run: would cancel stale unfilled opening entry limit order to free buying power"
            );
        }
        return (0, BTreeSet::new());
    }

    let mut cancelled_ids: Vec<String> = Vec::new();
    for cand in &stale_candidates {
        let oid = &cand.broker_order_ref;
        let sym = &cand.symbol;
        tracing::info!(
            symbol = %sym,
            broker_order_ref = %oid,
            side = %cand.side.as_wire_str(),
            qty = %cand.qty,
            limit_price = ?cand.limit_price,
            time_in_force = ?cand.time_in_force,
            age_secs = cand.age_secs,
            threshold_secs,
            "cancelling stale unfilled opening entry limit order to free buying power"
        );
        match broker.cancel_order(oid).await {
            Ok(()) => {
                cancelled_ids.push(oid.clone());
            }
            Err(BrokerError::HttpStatus { status, body }) if status == 404 || status == 422 => {
                tracing::info!(
                    symbol = %sym,
                    broker_order_ref = %oid,
                    status,
                    body = %body,
                    "stale opening entry limit order already closed/filled on broker"
                );
            }
            Err(err) => {
                tracing::warn!(
                    symbol = %sym,
                    broker_order_ref = %oid,
                    error = %err,
                    "failed to cancel stale unfilled opening entry limit order; continuing cycle"
                );
            }
        }
    }

    if cancelled_ids.is_empty() {
        return (0, BTreeSet::new());
    }

    let cancelled_set: HashSet<&str> = cancelled_ids.iter().map(String::as_str).collect();
    for attempt in 0..5u32 {
        if let Ok(latest_open) = broker.list_open_orders().await {
            let still_open = latest_open
                .iter()
                .any(|o| cancelled_set.contains(o.broker_order_ref.as_str()));
            *open_orders = latest_open;
            if !still_open {
                break;
            }
        }
        if attempt < 4 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    if let Ok(refreshed_snap) = broker.get_account_snapshot().await {
        *pre_snapshot = refreshed_snap;
        runtime_state
            .funding_ledger
            .apply_to_pre_snapshot(pre_snapshot, runtime_state.cumulative_realized_pnl());
    }

    // Mark confirmed unfilled cancelled entry plans/orders cleanly so ExitOrderManager doesn't
    // keep polling a cancelled entry order. Fail closed when get_order_status errors so a filled
    // order whose status read failed is never silently discarded.
    let now_iso = Utc::now().to_rfc3339();
    let mut confirmed_canceled: BTreeSet<String> = BTreeSet::new();
    for oid in &cancelled_ids {
        let confirmed_unfilled_canceled = match broker.get_order_status(oid).await {
            Ok(st) => {
                let sl = st.status.trim().to_ascii_lowercase();
                matches!(sl.as_str(), "canceled" | "cancelled" | "expired")
                    && st.filled_quantity.is_zero()
            }
            Err(err) => {
                tracing::warn!(
                    broker_order_ref = %oid,
                    error = %err,
                    "get_order_status failed after cancelling stale entry order; keeping pending order/exit plan until verified"
                );
                false
            }
        };
        if confirmed_unfilled_canceled {
            runtime_state.complete_pending_order(oid);
            confirmed_canceled.insert(oid.clone());
            if let Some(plan) = runtime_state.pending_exit_plans.get_mut(oid) {
                if plan.status == PendingExitPlanStatus::AwaitingEntryFill {
                    plan.status = PendingExitPlanStatus::Canceled;
                    plan.updated_at_utc = now_iso.clone();
                }
            }
        }
    }

    (cancelled_ids.len(), confirmed_canceled)
}

/// Minimum local client-side spacing (seconds) between periodic strategy-review trigger probes.
/// The QuantVibe platform enforces the user's exact configured interval (default 6 hours) and
/// enabled flag, returning `skipped_not_due` / `skipped_disabled` idempotently when not due.
pub const STRATEGY_REVIEW_CHECK_MIN_INTERVAL_SECS: u64 = 900;

pub fn should_check_strategy_review(
    last_check: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    match last_check {
        None => true,
        Some(prev) => now.saturating_duration_since(prev)
            >= Duration::from_secs(STRATEGY_REVIEW_CHECK_MIN_INTERVAL_SECS),
    }
}

/// Best-effort, non-blocking periodic strategy review trigger.
/// Intended to be spawned in a detached task so trading cycles are NEVER delayed or failed
/// by network errors, 404s on older platforms, or long-running review models.
pub async fn maybe_trigger_periodic_strategy_review(
    client: QuantVibeClient,
    agent_id: String,
) {
    let clean_id = agent_id.trim();
    if clean_id.is_empty() || !client.has_api_key() {
        return;
    }
    match client.trigger_strategy_review(clean_id).await {
        Ok(resp) => match resp.status.as_str() {
            "completed" => {
                let headline = resp
                    .review
                    .as_ref()
                    .and_then(|r| r.get("headline"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                tracing::info!(
                    agent_id = %clean_id,
                    headline = %headline,
                    "periodic platform strategy review completed"
                );
            }
            "skipped_not_due" | "skipped_disabled" | "skipped_in_progress" => {
                tracing::debug!(
                    agent_id = %clean_id,
                    status = %resp.status,
                    next_due_at_utc = %resp.next_due_at_utc,
                    retry_after_seconds = resp.retry_after_seconds,
                    "periodic platform strategy review check skipped"
                );
            }
            other => {
                tracing::debug!(
                    agent_id = %clean_id,
                    status = %other,
                    "periodic platform strategy review returned status"
                );
            }
        },
        Err(QuantVibeClientError::HttpStatus { status: 404, .. }) => {
            tracing::debug!(
                agent_id = %clean_id,
                "platform strategy review endpoint not available (404); ignoring"
            );
        }
        Err(err) => {
            tracing::debug!(
                agent_id = %clean_id,
                error = %err,
                "periodic platform strategy review trigger skipped due to non-fatal error"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::{AssetType, OrderType};

    #[test]
    fn strategy_review_check_throttle_gates_rapid_loops() {
        let t0 = std::time::Instant::now();
        assert!(should_check_strategy_review(None, t0));
        assert!(!should_check_strategy_review(
            Some(t0),
            t0 + Duration::from_secs(STRATEGY_REVIEW_CHECK_MIN_INTERVAL_SECS - 1)
        ));
        assert!(should_check_strategy_review(
            Some(t0),
            t0 + Duration::from_secs(STRATEGY_REVIEW_CHECK_MIN_INTERVAL_SECS)
        ));
    }

    #[test]
    fn agent_client_order_id_is_deterministic_scoped_and_within_48_chars() {
        let ord = OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: FixedDecimal::from_str_exact("10").unwrap(),
            limit_price: Some(FixedDecimal::from_str_exact("125").unwrap()),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: None,
            order_class: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "test".into(),
        };
        let id1 = compute_agent_client_order_id("agent-live-1", "run-1", 0, &ord);
        let id2 = compute_agent_client_order_id("agent-live-1", "run-1", 0, &ord);
        let id3 = compute_agent_client_order_id("agent-live-2", "run-1", 0, &ord);
        assert_eq!(id1, id2);
        assert_ne!(id1, id3);
        assert!(id1.len() <= 48);
        assert!(id1.starts_with(&agent_order_id_prefix("agent-live-1")));
        assert!(!id3.starts_with(&agent_order_id_prefix("agent-live-1")));
    }

    #[test]
    fn remote_template_risk_profile_is_clamped_and_cannot_loosen_bundled_bounds() {
        let bundled = get_bundled_template("system-value-core-quant").unwrap();
        let loosened = TemplateRiskProfile {
            allow_options: true,
            allow_short: true,
            max_single_position_pct: 1.0,
            max_options_allocation_pct: 1.0,
            max_single_option_position_pct: Some(0.5),
            max_daily_drawdown_pct: Some(0.25),
            same_session_reentry_cooldown_mins: Some(120),
            max_single_underlying_delta_pct: None,
            max_option_iv: None,
            block_entries_on_ground_truth_unavailable: None,
            regime_policy: None,
            max_orders_per_cycle: 100,
            allow_market_orders: true,
            allow_stop_market_orders: true,
            max_limit_collar_pct: 0.5,
            allow_extended_hours: true,
            require_bracket_on_entry: false,
            auto_place_exit_orders: false,
            wash_sale_policy: crate::wash_sale::WashSalePolicy::Off,
            min_reward_risk_ratio: Some(0.1),
            min_discretionary_close_rr: None,
            max_trade_risk_pct_nav: Some(0.5),
        };
        let clamped = clamp_remote_risk_profile(&loosened, &bundled.risk_profile);
        assert!(clamped.require_bracket_on_entry);
        assert!(clamped.auto_place_exit_orders);
        assert_eq!(clamped.wash_sale_policy, crate::wash_sale::WashSalePolicy::Warn);
        assert!(!clamped.allow_market_orders);
        assert!(!clamped.allow_stop_market_orders);
        assert!(!clamped.allow_options);
        assert!(!clamped.allow_short);
        assert!(clamped.max_single_position_pct <= bundled.risk_profile.max_single_position_pct);
        assert!(clamped.max_orders_per_cycle <= bundled.risk_profile.max_orders_per_cycle);
        assert!(clamped.max_limit_collar_pct <= bundled.risk_profile.max_limit_collar_pct);
        assert_eq!(clamped.min_reward_risk_ratio, Some(0.50));
        assert_eq!(clamped.max_trade_risk_pct_nav, Some(0.5));

        for bad in [0.0_f64, -0.1, f64::NAN] {
            let mut bad_remote = loosened.clone();
            bad_remote.min_reward_risk_ratio = Some(bad);
            bad_remote.max_trade_risk_pct_nav = Some(bad);

            let mut baseline_with_bounds = bundled.risk_profile.clone();
            baseline_with_bounds.min_reward_risk_ratio = Some(1.50);
            baseline_with_bounds.max_trade_risk_pct_nav = Some(0.015);
            let clamped_b = clamp_remote_risk_profile(&bad_remote, &baseline_with_bounds);
            assert_eq!(clamped_b.min_reward_risk_ratio, Some(1.50));
            assert_eq!(clamped_b.max_trade_risk_pct_nav, Some(0.015));

            let clamped_none = clamp_remote_risk_profile(&bad_remote, &bundled.risk_profile);
            assert_eq!(clamped_none.min_reward_risk_ratio, Some(0.50));
            assert_eq!(clamped_none.max_trade_risk_pct_nav, None);
        }
    }

    #[test]
    fn resolve_order_rationale_prefers_order_then_symbol_thesis_then_run_thesis() {
        use crate::wire::{
            AutoTradeCapitalDeploymentProto, AutoTradeReviewedInvestmentProto,
            AutoTradeRunAnalysisProto, AutoTradeThinkingStepProto,
        };

        let mut ord = OrderIntent {
            client_order_id: "qv-test-1".into(),
            symbol: "BRK-B".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: FixedDecimal::from_str_exact("2").unwrap(),
            limit_price: Some(FixedDecimal::from_str_exact("480").unwrap()),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: None,
            order_class: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "  Explicit AI entry reason.  ".into(),
        };
        let mut analysis = AutoTradeRunAnalysisProto {
            reviewed_investments: vec![AutoTradeReviewedInvestmentProto {
                symbol: "BRK.B".into(),
                decision_reason: "Berkshire insurance float + 24% margin of safety.".into(),
                opinion_summary: "Wide moat".into(),
                ..Default::default()
            }],
            capital_deployment: Some(AutoTradeCapitalDeploymentProto {
                rationale: "Deploying 15% of excess cash into Grade A compounders.".into(),
                ..Default::default()
            }),
            thinking_process: vec![AutoTradeThinkingStepProto {
                step: 1,
                conclusion: "Allocate selectively to highest conviction names.".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        // 1. Explicit order rationale wins.
        assert_eq!(
            resolve_order_rationale(&ord, &analysis),
            "Explicit AI entry reason."
        );

        // 2. Blank order rationale falls back to matching symbol decision_reason (with BRK-B/BRK.B parity).
        ord.rationale = "   ".into();
        assert_eq!(
            resolve_order_rationale(&ord, &analysis),
            "Berkshire insurance float + 24% margin of safety."
        );

        // 3. Falls back to capital_deployment.rationale if symbol review has no reason.
        analysis.reviewed_investments.clear();
        assert_eq!(
            resolve_order_rationale(&ord, &analysis),
            "Deploying 15% of excess cash into Grade A compounders."
        );

        // 4. Falls back to thinking_process conclusion if capital_deployment is absent.
        analysis.capital_deployment = None;
        assert_eq!(
            resolve_order_rationale(&ord, &analysis),
            "Allocate selectively to highest conviction names."
        );

        // 5. Generic broker-synthesized placeholders are recognized for delayed-fill hydration.
        assert!(is_generic_or_empty_fill_rationale(""));
        assert!(is_generic_or_empty_fill_rationale("   "));
        assert!(is_generic_or_empty_fill_rationale(
            "Synced Alpaca LIMIT fill (filled): BUY BRK.B @ 480"
        ));
        assert!(is_generic_or_empty_fill_rationale(
            "Synced Alpaca FILL activity: BUY BRK.B @ 480"
        ));
        assert!(is_generic_or_empty_fill_rationale(
            "Synced trade_gateway fill: BUY BRK.B @ 480"
        ));
        assert!(!is_generic_or_empty_fill_rationale(
            "Berkshire insurance float + 24% margin of safety."
        ));
    }

    #[test]
    fn broker_quote_merge_never_clobbers_fresher_premarket_platform_quote() {
        let fresh_platform = LiveQuote {
            symbol: "MSFT".into(),
            bid_price: None,
            ask_price: None,
            last_price: Some(FixedDecimal::from_str_exact("453.00").unwrap()),
            timestamp_utc: Some("2026-12-07T09:50:47Z".into()),
        };
        let stale_iex_friday = LiveQuote {
            symbol: "MSFT".into(),
            bid_price: Some(FixedDecimal::from_str_exact("467.00").unwrap()),
            ask_price: Some(FixedDecimal::from_str_exact("467.20").unwrap()),
            last_price: Some(FixedDecimal::from_str_exact("467.10").unwrap()),
            timestamp_utc: Some("2026-12-04T20:59:59Z".into()),
        };
        assert!(
            !should_prefer_broker_quote(Some(&fresh_platform), &stale_iex_friday),
            "stale Friday IEX broker quote must not clobber fresh Pre-Market platform quote"
        );

        let fresher_rth_broker = LiveQuote {
            symbol: "MSFT".into(),
            bid_price: Some(FixedDecimal::from_str_exact("454.10").unwrap()),
            ask_price: Some(FixedDecimal::from_str_exact("454.20").unwrap()),
            last_price: Some(FixedDecimal::from_str_exact("454.15").unwrap()),
            timestamp_utc: Some("2026-12-07T14:35:00Z".into()),
        };
        assert!(
            should_prefer_broker_quote(Some(&fresh_platform), &fresher_rth_broker),
            "fresher broker quote must override older platform quote"
        );
        assert!(
            should_prefer_broker_quote(None, &stale_iex_friday),
            "broker quote for symbol absent from platform quotes must be inserted"
        );
    }

    #[test]
    fn quote_needs_broker_refresh_detects_daily_parquet_and_stale_quotes() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-08T16:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let parquet_q = serde_json::json!({
            "symbol": "MU",
            "price": 100.0,
            "source": "daily_parquet",
            "as_of_utc": "2026-12-08T15:59:30Z"
        });
        assert!(quote_needs_broker_refresh(&parquet_q, now, 300));

        let stale_live_q = serde_json::json!({
            "symbol": "MU",
            "price": 100.0,
            "source": "live_snapshot",
            "as_of_utc": "2026-12-08T15:40:00Z"
        });
        assert!(quote_needs_broker_refresh(&stale_live_q, now, 300));

        let fresh_live_q = serde_json::json!({
            "symbol": "SOXL",
            "price": 32.0,
            "source": "live_snapshot",
            "as_of_utc": "2026-12-08T15:58:00Z"
        });
        assert!(!quote_needs_broker_refresh(&fresh_live_q, now, 300));
    }

    #[test]
    fn select_option_chain_candidates_prioritizes_watchlist_then_high_beta_and_skips_occ_crypto() {
        let watched = vec!["AMD".to_string(), "BTC-USD".to_string(), "NVDA260619C00150000".to_string()];
        let symbols = vec![
            "KO".to_string(),
            "JNJ".to_string(),
            "SOXL".to_string(),
            "PLTR".to_string(),
            "NVDA".to_string(),
            "TQQQ".to_string(),
        ];
        let mut discovery_meta = BTreeMap::new();
        discovery_meta.insert(
            "SOXL".to_string(),
            ("Leveraged ETF".to_string(), "3x semiconductor momentum leader".to_string()),
        );
        discovery_meta.insert(
            "PLTR".to_string(),
            ("Momentum".to_string(), "High-beta breakout catalyst".to_string()),
        );
        let picked = select_option_chain_candidates(
            &watched,
            &symbols,
            &discovery_meta,
            &BTreeMap::new(),
            4,
        );
        assert_eq!(picked.len(), 4);
        assert_eq!(picked[0], "AMD", "watched symbol must be first");
        assert!(picked.contains(&"SOXL".to_string()));
        assert!(picked.contains(&"PLTR".to_string()));
        assert!(!picked.contains(&"BTC-USD".to_string()));
        assert!(!picked.contains(&"NVDA260619C00150000".to_string()));
        assert!(!picked.contains(&"KO".to_string()));
    }

    #[test]
    fn filter_and_curate_option_chain_enforces_ge_1_dte_liquidity_and_curated_slice() {
        let today = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
        let raw = serde_json::json!({
            "status": "ok",
            "symbol": "NVDA",
            "spot_price": 150.0,
            "as_of_utc": "2026-06-01T15:00:00Z",
            "pricing_source": "live_option_chain",
            "contracts": [
                // 0-DTE must be rejected
                {"expiration": "2026-06-01", "option_type": "CALL", "strike": 150.0, "bid": 1.0, "ask": 1.1, "mark_price": 1.05, "dte": 0.1, "is_0dte": true, "volume": 5000, "open_interest": 10000},
                // > 35 DTE must be rejected
                {"expiration": "2026-08-21", "option_type": "CALL", "strike": 150.0, "bid": 12.0, "ask": 12.4, "mark_price": 12.2, "dte": 81.0, "volume": 500, "open_interest": 1000},
                // Wide spread (> 25%) must be rejected
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 152.5, "bid": 1.0, "ask": 2.0, "mark_price": 1.5, "dte": 18.0, "volume": 100, "open_interest": 200},
                // Zero-bid must be rejected
                {"expiration": "2026-06-19", "option_type": "PUT", "strike": 147.5, "bid": 0.0, "ask": 0.5, "mark_price": 0.25, "dte": 18.0, "volume": 100, "open_interest": 200},
                // Zero volume AND zero OI must be rejected
                {"expiration": "2026-06-19", "option_type": "PUT", "strike": 146.0, "bid": 3.0, "ask": 3.2, "mark_price": 3.1, "dte": 18.0, "volume": 0, "open_interest": 0},
                // 6 valid liquid >= 1 DTE CALLs -> curated down to 4 ATM/near-OTM
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 150.0, "bid": 5.10, "ask": 5.30, "mark_price": 5.20, "dte": 18.0, "delta": 0.51, "iv": 0.54, "volume": 1200, "open_interest": 4500},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 152.5, "bid": 4.10, "ask": 4.30, "mark_price": 4.20, "dte": 18.0, "delta": 0.44, "iv": 0.53, "volume": 900, "open_interest": 3200},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 155.0, "bid": 3.20, "ask": 3.40, "mark_price": 3.30, "dte": 18.0, "delta": 0.37, "iv": 0.52, "volume": 800, "open_interest": 2900},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 157.5, "bid": 2.40, "ask": 2.60, "mark_price": 2.50, "dte": 18.0, "delta": 0.31, "iv": 0.52, "volume": 600, "open_interest": 2100},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 165.0, "bid": 1.10, "ask": 1.20, "mark_price": 1.15, "dte": 18.0, "delta": 0.16, "iv": 0.55, "volume": 400, "open_interest": 1500},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 175.0, "bid": 0.45, "ask": 0.50, "mark_price": 0.475, "dte": 18.0, "delta": 0.08, "iv": 0.58, "volume": 300, "open_interest": 1000},
                // 2 valid liquid >= 1 DTE PUTs
                {"expiration": "2026-06-19", "option_type": "PUT", "strike": 150.0, "bid": 4.80, "ask": 5.00, "mark_price": 4.90, "dte": 18.0, "delta": -0.49, "iv": 0.55, "volume": 1100, "open_interest": 4000},
                {"expiration": "2026-06-19", "option_type": "PUT", "strike": 145.0, "bid": 2.90, "ask": 3.10, "mark_price": 3.00, "dte": 18.0, "delta": -0.35, "iv": 0.56, "volume": 750, "open_interest": 2600}
            ]
        });

        let chain = filter_and_curate_option_chain(&raw, "NVDA", Some(150.0), today)
            .expect("valid chain must hydrate");
        assert_eq!(chain.underlying, "NVDA");
        assert_eq!(chain.calls.len(), 4, "must cap at 4 ATM/near-OTM calls");
        assert_eq!(chain.puts.len(), 2);
        assert!(chain.all_contracts().all(|c| c.dte >= 1 && c.dte <= 35));
        assert!(chain.calls.iter().any(|c| c.occ_symbol == "NVDA260619C00150000"));
        assert!(chain.puts.iter().any(|c| c.occ_symbol == "NVDA260619P00145000"));
        assert!(!chain.calls.iter().any(|c| c.strike == 175.0));

        // Unavailable / empty chain returns None gracefully
        let unavail = serde_json::json!({"status": "unavailable", "contracts": []});
        assert!(filter_and_curate_option_chain(&unavail, "NVDA", Some(150.0), today).is_none());

        // Synthetic Black-Scholes chain (e.g. black_scholes_real_vol with no bid/ask) MUST fail closed
        let synthetic_bsm = serde_json::json!({
            "status": "ok",
            "symbol": "APP",
            "spot_price": 433.89,
            "as_of_utc": "2026-06-01T15:00:00Z",
            "pricing_source": "black_scholes_real_vol(daily_parquet)",
            "is_synthetic": true,
            "contracts": [
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 435.0, "mark_price": 43.2311, "dte": 18.0, "delta": 0.5504, "iv": 0.869}
            ]
        });
        assert!(
            filter_and_curate_option_chain(&synthetic_bsm, "APP", Some(433.89), today).is_none(),
            "synthetic Black-Scholes option chain must never be hydrated for execution"
        );

        // Missing bid/ask OR wide >10% spread (e.g. $29.80 bid / $41.00 ask = 31.6%) MUST fail closed
        let wide_or_onesided = serde_json::json!({
            "status": "ok",
            "symbol": "APP",
            "spot_price": 433.89,
            "as_of_utc": "2026-06-01T15:00:00Z",
            "pricing_source": "live_option_chain",
            "contracts": [
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 435.0, "mark_price": 43.23, "dte": 18.0},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 440.0, "bid": 29.80, "ask": 41.00, "mark_price": 35.40, "dte": 18.0, "volume": 200, "open_interest": 500}
            ]
        });
        assert!(
            filter_and_curate_option_chain(&wide_or_onesided, "APP", Some(433.89), today).is_none(),
            "one-sided or >10% spread option contracts must never be hydrated"
        );
    }

    #[test]
    fn affordable_option_curation_surfaces_executable_contracts_for_small_accounts_without_grounding_loss() {
        let today = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
        // Realistic QQQ chain: 6 closer ATM/near-OTM 18-DTE calls ($6.50-$13.00 = $650-$1300/contract,
        // which fill all 4 legacy curation slots around 0-3% OTM) plus 2 liquid affordable near-OTM calls
        // (+4.7% and +5.3% OTM at $2.85-$4.20 = $285-$420/contract) within the $500 single-option cap.
        let raw = serde_json::json!({
            "status": "ok",
            "symbol": "QQQ",
            "spot_price": 680.0,
            "as_of_utc": "2026-06-01T15:00:00Z",
            "pricing_source": "live_option_chain",
            "contracts": [
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 680.0, "bid": 12.60, "ask": 13.00, "mark_price": 12.80, "dte": 18.0, "volume": 5000, "open_interest": 12000},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 685.0, "bid": 10.60, "ask": 11.00, "mark_price": 10.80, "dte": 18.0, "volume": 4200, "open_interest": 9000},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 690.0, "bid": 8.80, "ask": 9.20, "mark_price": 9.00, "dte": 18.0, "volume": 4000, "open_interest": 8800},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 695.0, "bid": 7.60, "ask": 8.00, "mark_price": 7.80, "dte": 18.0, "volume": 3800, "open_interest": 8500},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 700.0, "bid": 6.60, "ask": 7.00, "mark_price": 6.80, "dte": 18.0, "volume": 3100, "open_interest": 7000},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 704.0, "bid": 5.80, "ask": 6.10, "mark_price": 5.95, "dte": 18.0, "volume": 2900, "open_interest": 6800},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 712.0, "bid": 4.00, "ask": 4.20, "mark_price": 4.10, "dte": 18.0, "volume": 2400, "open_interest": 6500},
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 716.0, "bid": 2.70, "ask": 2.85, "mark_price": 2.78, "dte": 18.0, "volume": 1900, "open_interest": 5200}
            ]
        });

        // $10k account (codex_short-term-alpha) with 5% single-option cap = $500 max contract cost
        let small_account = AccountSnapshot {
            equity_nav: FixedDecimal::from_i64(10_000).unwrap(),
            cash: FixedDecimal::from_i64(4_750).unwrap(),
            buying_power: FixedDecimal::from_i64(4_750).unwrap(),
            ..AccountSnapshot::default()
        };
        let policy = RiskPolicy {
            allow_options: true,
            max_options_allocation_pct: FixedDecimal::from_f64_checked(0.15).unwrap(),
            max_single_option_position_pct: Some(FixedDecimal::from_f64_checked(0.05).unwrap()),
            max_single_position_pct: FixedDecimal::from_f64_checked(0.20).unwrap(),
            ..RiskPolicy::default()
        };
        let budget = max_affordable_option_contract_notional(&small_account, &policy).unwrap();
        assert!((budget - 500.0).abs() < 1e-6);

        // BEFORE (budget-unaware curation): all 4 hydrated calls exceed the $500 cap -> 0 executable!
        let legacy = filter_and_curate_option_chain(&raw, "QQQ", Some(680.0), today).unwrap();
        let legacy_executable = legacy
            .calls
            .iter()
            .filter(|c| c.ask.unwrap_or(c.mark) * 100.0 <= budget)
            .count();
        assert_eq!(legacy_executable, 0, "legacy curation picked 0 affordable calls for $10k account");

        // AFTER (budget-aware curation): 100% of hydrated calls (2/2) are liquid AND <= $500!
        let curated = filter_and_curate_option_chain_with_budget(
            &raw,
            "QQQ",
            Some(680.0),
            today,
            Some(budget),
        )
        .unwrap();
        assert_eq!(curated.calls.len(), 2);
        assert!(curated
            .calls
            .iter()
            .all(|c| c.ask.unwrap() * 100.0 <= budget && c.dte >= 1));
        assert!(curated.calls.iter().any(|c| (c.strike - 712.0).abs() < 1e-6 && (c.ask.unwrap() - 4.20).abs() < 1e-6));
        assert!(curated.calls.iter().any(|c| (c.strike - 716.0).abs() < 1e-6 && (c.ask.unwrap() - 2.85).abs() < 1e-6));
    }

    #[test]
    fn select_stale_opening_entry_orders_cancels_only_stale_unfilled_agent_entries_and_protects_exits() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-06-15T15:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let stale_ts = (now - chrono::Duration::seconds(1800)).to_rfc3339();
        let fresh_ts = (now - chrono::Duration::seconds(300)).to_rfc3339();
        let prefix = agent_order_id_prefix("ag_short-term-alpha");

        let mut policy = RiskPolicy {
            allow_short: true,
            ..RiskPolicy::default()
        };

        let snapshot = AccountSnapshot {
            positions: vec![
                crate::risk::PositionSnapshot {
                    symbol: "AAPL".into(),
                    asset_type: AssetType::Equity,
                    quantity: FixedDecimal::from_str_exact("10").unwrap(),
                    avg_cost: FixedDecimal::from_str_exact("200").unwrap(),
                    mark_price: FixedDecimal::from_str_exact("205").unwrap(),
                    market_value: FixedDecimal::from_str_exact("2050").unwrap(),
                    unrealized_pnl: FixedDecimal::from_str_exact("50").unwrap(),
                    option_type: None,
                    strike: None,
                    expiration: None,
                },
                crate::risk::PositionSnapshot {
                    symbol: "TSLA".into(),
                    asset_type: AssetType::Equity,
                    quantity: FixedDecimal::from_str_exact("-5").unwrap(),
                    avg_cost: FixedDecimal::from_str_exact("250").unwrap(),
                    mark_price: FixedDecimal::from_str_exact("240").unwrap(),
                    market_value: FixedDecimal::from_str_exact("-1200").unwrap(),
                    unrealized_pnl: FixedDecimal::from_str_exact("50").unwrap(),
                    option_type: None,
                    strike: None,
                    expiration: None,
                },
            ],
            ..Default::default()
        };

        let make_order = |id: &str,
                          cid: &str,
                          sym: &str,
                          side: OrderSide,
                          otype: OrderType,
                          class: Option<&str>,
                          tif: &str,
                          status: &str,
                          filled: &str,
                          stop: Option<&str>,
                          parent: Option<&str>,
                          ts: Option<String>| OpenOrder {
            broker_order_ref: id.into(),
            client_order_id: cid.into(),
            symbol: sym.into(),
            asset_type: AssetType::Equity,
            side,
            order_type: otype,
            quantity: FixedDecimal::from_str_exact("10").unwrap(),
            filled_quantity: FixedDecimal::from_str_exact(filled).unwrap(),
            remaining_quantity: FixedDecimal::from_str_exact("10")
                .unwrap()
                .checked_sub(FixedDecimal::from_str_exact(filled).unwrap())
                .unwrap(),
            notional: None,
            limit_price: Some(FixedDecimal::from_str_exact("100").unwrap()),
            stop_price: stop.map(|s| FixedDecimal::from_str_exact(s).unwrap()),
            status: status.into(),
            order_class: class.map(str::to_string),
            time_in_force: Some(tif.into()),
            submitted_at_utc: ts,
            parent_order_id: parent.map(str::to_string),
        };

        let open_orders = vec![
            // 1. SHOULD CANCEL: stale unfilled GTC opening BUY bracket parent (flat position)
            make_order("ord-stale-buy", &format!("{prefix}1"), "NVDA", OrderSide::Buy, OrderType::Limit, Some("bracket"), "gtc", "new", "0", None, None, Some(stale_ts.clone())),
            // 2. SHOULD CANCEL: stale unfilled opening SELL_SHORT limit (flat position, allow_short=true)
            make_order("ord-stale-short", &format!("{prefix}2"), "AMD", OrderSide::Sell, OrderType::Limit, Some("simple"), "day", "accepted", "0", None, None, Some(stale_ts.clone())),
            // 3. MUST PRESERVE: fresh opening BUY (< 1200s threshold)
            make_order("ord-fresh-buy", &format!("{prefix}3"), "META", OrderSide::Buy, OrderType::Limit, Some("bracket"), "gtc", "new", "0", None, None, Some(fresh_ts)),
            // 4. MUST PRESERVE: protective take-profit SELL limit on existing LONG AAPL
            make_order("ord-tp-aapl", &format!("{prefix}4"), "AAPL", OrderSide::Sell, OrderType::Limit, Some("simple"), "gtc", "new", "0", None, None, Some(stale_ts.clone())),
            // 5. MUST PRESERVE: protective stop-loss on existing LONG AAPL
            make_order("ord-sl-aapl", &format!("{prefix}5"), "AAPL", OrderSide::Sell, OrderType::StopLimit, Some("oco"), "gtc", "new", "0", Some("190"), None, Some(stale_ts.clone())),
            // 6. MUST PRESERVE: bracket child leg (`parent_order_id = Some`)
            make_order("ord-child-leg", &format!("{prefix}6"), "NVDA", OrderSide::Sell, OrderType::Limit, Some("bracket"), "gtc", "held", "0", None, Some("ord-stale-buy"), Some(stale_ts.clone())),
            // 7. MUST PRESERVE: closing BUY-to-cover on existing SHORT TSLA
            make_order("ord-cover-tsla", &format!("{prefix}7"), "TSLA", OrderSide::Buy, OrderType::Limit, Some("simple"), "gtc", "new", "0", None, None, Some(stale_ts.clone())),
            // 8. MUST PRESERVE: gateway exit_* order
            make_order("ord-exit-prefix", "exit_abc_123", "MSFT", OrderSide::Sell, OrderType::Limit, Some("simple"), "gtc", "new", "0", None, None, Some(stale_ts.clone())),
            // 9. MUST PRESERVE: foreign/manual human BUY order
            make_order("ord-foreign", "manual-human-buy-1", "NFLX", OrderSide::Buy, OrderType::Limit, Some("simple"), "gtc", "new", "0", None, None, Some(stale_ts.clone())),
            // 10. MUST PRESERVE: partially filled opening BUY order
            make_order("ord-partial", &format!("{prefix}10"), "AMZN", OrderSide::Buy, OrderType::Limit, Some("simple"), "day", "partially_filled", "3", None, None, Some(stale_ts.clone())),
            // 11. MUST PRESERVE: OCO order class
            make_order("ord-oco", &format!("{prefix}11"), "SPY", OrderSide::Buy, OrderType::Limit, Some("oco"), "gtc", "new", "0", None, None, Some(stale_ts)),
        ];

        let selected = select_stale_opening_entry_orders(
            &open_orders,
            &snapshot,
            &policy,
            &prefix,
            &HashSet::new(),
            &HashSet::new(),
            None,
            MarketSession::Regular,
            300, // threshold = max(600, 1200) = 1200s
            now,
        );
        let ids: Vec<&str> = selected.iter().map(|(o, _)| o.broker_order_ref.as_str()).collect();
        assert_eq!(ids, vec!["ord-stale-buy", "ord-stale-short"]);

        // Closed market must preserve ALL orders
        let closed_sel = select_stale_opening_entry_orders(
            &open_orders,
            &snapshot,
            &policy,
            &prefix,
            &HashSet::new(),
            &HashSet::new(),
            None,
            MarketSession::Closed,
            300,
            now,
        );
        assert!(closed_sel.is_empty());

        // AfterHours must NOT cancel GTC orders (only DAY extended-hours orders if allow_extended_hours)
        let ah_sel = select_stale_opening_entry_orders(
            &open_orders,
            &snapshot,
            &policy,
            &prefix,
            &HashSet::new(),
            &HashSet::new(),
            None,
            MarketSession::AfterHours,
            300,
            now,
        );
        let ah_ids: Vec<&str> = ah_sel.iter().map(|(o, _)| o.broker_order_ref.as_str()).collect();
        assert_eq!(ah_ids, vec!["ord-stale-short"]);

        // Long-only account (`allow_short=false`) must NEVER cancel SELL orders even when flat
        policy.allow_short = false;
        let long_only_sel = select_stale_opening_entry_orders(
            &open_orders,
            &snapshot,
            &policy,
            &prefix,
            &HashSet::new(),
            &HashSet::new(),
            None,
            MarketSession::Regular,
            300,
            now,
        );
        let lo_ids: Vec<&str> = long_only_sel.iter().map(|(o, _)| o.broker_order_ref.as_str()).collect();
        assert_eq!(lo_ids, vec!["ord-stale-buy"]);
    }

    #[tokio::test]
    async fn local_only_without_api_key_reads_local_platform_without_pushing_telemetry() {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let paths_clone = Arc::clone(&recorded_paths);

        let server = tokio::spawn(async move {
            for _ in 0..8 {
                let Ok((mut stream, _)) =
                    tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
                        .await
                        .unwrap_or_else(|_| Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "done")))
                else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let raw = String::from_utf8_lossy(&buf[..n]);
                let first_line = raw.lines().next().unwrap_or("");
                let method = first_line.split_whitespace().next().unwrap_or("");
                let path = first_line.split_whitespace().nth(1).unwrap_or("");
                paths_clone.lock().unwrap().push(format!("{method} {path}"));

                let (status, body) = if path.starts_with("/api/v1/platform/quotes") {
                    (
                        "200 OK",
                        r#"{"quotes":{"SPY":{"symbol":"SPY","price":580.25,"source":"live_snapshot","as_of_utc":"2026-12-08T15:58:00Z"}}}"#,
                    )
                } else if path.starts_with("/api/v1/platform/ground-truth/SPY") {
                    (
                        "200 OK",
                        r#"{"snapshot_id":"snap-spy-local","symbol":"SPY","as_of_utc":"2026-12-08T15:58:00Z","spot_price":580.25,"numeric_ground_truth":{"spot_price":580.25}}"#,
                    )
                } else {
                    ("404 Not Found", r#"{"detail":"not found"}"#)
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let mut cfg = AgentConfig {
            agent_id: "ag_local_public_test".into(),
            api_base_url: format!("http://{addr}"),
            mcp_base_url: format!("http://{addr}"),
            symbols: vec!["SPY".into()],
            manage_only_configured_symbols: true,
            push_telemetry: true,
            ..Default::default()
        };
        let mut env = BTreeMap::new();
        env.insert("QUANTVIBE_LOCAL_ONLY".to_string(), "1".to_string());
        cfg.apply_env_map(&env).unwrap();

        let client = QuantVibeClient::from_config(&cfg, None)
            .unwrap()
            .with_retry_config(0, 10);
        let broker = crate::broker::test_broker::MockBroker::new(50_000.0);
        let adapter = crate::adapters::deterministic::DeterministicAdapter::new();

        let summary = run_once_cycle(
            &cfg,
            &client,
            &broker,
            &adapter,
            CycleOptions {
                dry_run: true,
                no_telemetry: false,
                allow_live: false,
                now_override: None,
            },
        )
        .await
        .unwrap();
        assert!(!summary.telemetry_pushed);

        drop(server);
        let seen = recorded_paths.lock().unwrap().clone();
        assert!(
            seen.iter().any(|p| p.starts_with("GET /api/v1/platform/quotes")),
            "expected local_only without API key to fetch local platform quotes, got {seen:?}"
        );
        assert!(
            seen.iter()
                .any(|p| p.starts_with("GET /api/v1/platform/ground-truth/SPY")),
            "expected local_only without API key to fetch local ground truth, got {seen:?}"
        );
        assert!(
            !seen.iter().any(|p| p.contains("/telemetry/")),
            "expected zero telemetry writes without API key, got {seen:?}"
        );
    }

    #[tokio::test]
    async fn execute_order_adjustments_defers_attach_exit_when_ext_hours_disabled_or_closed() {
        let cfg = AgentConfig::default();
        let broker = crate::broker::test_broker::MockBroker::new(50_000.0);
        let caps = crate::broker::BrokerCapabilities {
            supports_extended_hours: true,
            ..Default::default()
        };
        let snap = AccountSnapshot {
            equity_nav: FixedDecimal::from_i64(50_000).unwrap(),
            cash: FixedDecimal::from_i64(48_000).unwrap(),
            buying_power: FixedDecimal::from_i64(48_000).unwrap(),
            positions: vec![crate::risk::PositionSnapshot {
                symbol: "AAPL".to_string(),
                asset_type: AssetType::Equity,
                quantity: FixedDecimal::from_i64(10).unwrap(),
                avg_cost: FixedDecimal::from_i64(200).unwrap(),
                mark_price: FixedDecimal::from_i64(202).unwrap(),
                market_value: FixedDecimal::from_i64(2020).unwrap(),
                unrealized_pnl: FixedDecimal::from_i64(20).unwrap(),
                option_type: None,
                strike: None,
                expiration: None,
            }],
            as_of_utc: Utc::now().to_rfc3339(),
            ..Default::default()
        };
        let adj = vec![OrderAdjustment {
            order_id: None,
            symbol: "AAPL".to_string(),
            new_limit_price: Some(FixedDecimal::from_i64(215).unwrap()),
            new_stop_price: Some(FixedDecimal::from_i64(192).unwrap()),
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "attach exit".to_string(),
        }];
        let mut rt = AgentRuntimeState::default();
        let empty_closing = BTreeSet::new();

        // 1. AfterHours with allow_extended_hours=false MUST defer attach_exit!
        let ah_ctx = MarketSessionContext {
            session_phase: "after_hours".to_string(),
            session: MarketSession::AfterHours,
            can_trade_equities: true,
            can_trade_options: false,
            is_extended_hours: true,
            schedule_mode: "23_5".to_string(),
            overnight_tradable_by_symbol: Default::default(),
        };
        let n_ah = execute_order_adjustments(
            &cfg,
            &broker,
            &caps,
            false,
            &snap,
            &[],
            None,
            &empty_closing,
            Some(&ah_ctx),
            "run-ah-disabled",
            &adj,
            &mut rt,
        )
        .await;
        assert_eq!(n_ah, 0, "attach_exit must defer during AfterHours when allow_extended_hours=false");

        // 2. MaintenanceBreak / Closed MUST defer attach_exit even when allow_extended_hours=true!
        for sess in [MarketSession::MaintenanceBreak, MarketSession::Closed] {
            let closed_ctx = MarketSessionContext {
                session_phase: sess.as_str().to_string(),
                session: sess,
                can_trade_equities: false,
                can_trade_options: false,
                is_extended_hours: false,
                schedule_mode: "23_5".to_string(),
                overnight_tradable_by_symbol: Default::default(),
            };
            let n_closed = execute_order_adjustments(
                &cfg,
                &broker,
                &caps,
                true,
                &snap,
                &[],
                None,
                &empty_closing,
                Some(&closed_ctx),
                "run-closed",
                &adj,
                &mut rt,
            )
            .await;
            assert_eq!(n_closed, 0, "attach_exit must defer during {sess:?}");
        }
        assert!(broker.list_open_orders().await.unwrap().is_empty());
    }

    #[test]
    fn test_is_candidate_ticker_filters_markdown_and_section_tokens() {
        for rejected in [
            "",
            "ACCOUNT",
            "STRATEGY_BREAKDOWN",
            "VERDICT",
            "SUMMARY",
            "PORTFOLIO",
            "FOO_BAR",
            "FOO..BAR",
            "A.B.C",
            "-SPY",
            "1234",
        ] {
            assert_eq!(
                is_candidate_ticker(rejected),
                None,
                "expected {rejected:?} to be rejected"
            );
        }
        for (raw, expected) in [
            ("spy", "SPY"),
            ("NVDA", "NVDA"),
            ("BRK-B", "BRK.B"),
            ("BRK.A", "BRK.A"),
            ("BTC-USD", "BTC-USD"),
            ("7203.T", "7203.T"),
            ("NVDA260619C00150000", "NVDA260619C00150000"),
        ] {
            assert_eq!(
                is_candidate_ticker(raw).as_deref(),
                Some(expected),
                "expected {raw:?} -> {expected:?}"
            );
        }
    }

    #[test]
    fn test_sync_existing_ground_truth_spot_updates_live_tape_and_preserves_metadata() {
        let mut numeric = BTreeMap::new();
        numeric.insert("spot_price".to_string(), 54.15);
        numeric.insert("U.spot_price".to_string(), 54.15);
        numeric.insert("price_metrics.last_close".to_string(), 54.15);
        let mut pack = GroundTruthPackProto {
            snapshot_id: "gt-u-eod".to_string(),
            symbol: "U".to_string(),
            as_of_utc: "2026-12-10T21:00:00Z".to_string(),
            snapshot_sha256: "orig-sha".to_string(),
            spot_price: Some(DecimalValue::from_str_exact("54.15").unwrap()),
            numeric_ground_truth: numeric,
            decision_card_json:
                r#"{"status":"ok","spot_price":54.15,"price_metrics":{"last_close":54.15}}"#
                    .to_string(),
            expires_at_utc: "2026-12-11T18:00:00Z".to_string(),
            hydrated_options: Vec::new(),
        };
        let live = FixedDecimal::from_str_exact("52.84").unwrap();
        sync_existing_ground_truth_spot(&mut pack, live, 52.84, Some(52.83), Some(52.85));

        assert!((pack.spot_f64() - 52.84).abs() < 1e-9);
        assert_eq!(pack.numeric_ground_truth.get("spot_price"), Some(&52.84));
        assert_eq!(pack.numeric_ground_truth.get("U.spot_price"), Some(&52.84));
        assert_eq!(
            pack.numeric_ground_truth.get("price_metrics.last_close"),
            Some(&54.15)
        );
        assert_eq!(pack.numeric_ground_truth.get("bid_price"), Some(&52.83));
        assert_eq!(pack.numeric_ground_truth.get("ask_price"), Some(&52.85));
        assert_eq!(pack.snapshot_id, "gt-u-eod");
        assert_eq!(pack.snapshot_sha256, "orig-sha");
        assert_eq!(pack.expires_at_utc, "2026-12-11T18:00:00Z");
        let card: Value = serde_json::from_str(&pack.decision_card_json).unwrap();
        assert_eq!(card["spot_price"], serde_json::json!(52.84));
        assert_eq!(
            card["price_metrics"]["last_close"],
            serde_json::json!(54.15)
        );

        let mut missing = GroundTruthPackProto {
            symbol: "U".to_string(),
            spot_price: None,
            ..Default::default()
        };
        sync_existing_ground_truth_spot(&mut missing, live, 52.84, Some(52.83), Some(52.85));
        assert!(missing.spot_price.is_none());
    }

    #[test]
    fn test_wide_spread_broker_quote_prefers_last_or_position_mark_over_distorted_midpoint() {
        let wide_no_last = LiveQuote {
            symbol: "U".to_string(),
            bid_price: Some(FixedDecimal::from_str_exact("50.43").unwrap()),
            ask_price: Some(FixedDecimal::from_str_exact("52.89").unwrap()),
            last_price: None,
            timestamp_utc: None,
        };
        let pos_mark = FixedDecimal::from_str_exact("52.74").unwrap();
        assert_eq!(effective_broker_spot(&wide_no_last, Some(pos_mark)), Some(pos_mark));

        let wide_with_last = LiveQuote {
            last_price: Some(FixedDecimal::from_str_exact("52.80").unwrap()),
            ..wide_no_last.clone()
        };
        assert_eq!(
            live_quote_mid_or_last(&wide_with_last),
            Some(FixedDecimal::from_str_exact("52.80").unwrap())
        );

        let tight = LiveQuote {
            symbol: "U".to_string(),
            bid_price: Some(FixedDecimal::from_str_exact("52.72").unwrap()),
            ask_price: Some(FixedDecimal::from_str_exact("52.76").unwrap()),
            last_price: Some(FixedDecimal::from_str_exact("52.80").unwrap()),
            timestamp_utc: None,
        };
        assert_eq!(
            effective_broker_spot(&tight, Some(pos_mark)),
            Some(FixedDecimal::from_str_exact("52.74").unwrap())
        );
    }

    #[test]
    fn test_sync_ground_truth_spots_from_quotes_respects_freshness_and_symbol_filter() {
        let now = Utc::now();
        let fresh_ts = now.to_rfc3339();
        let mut quotes = BTreeMap::new();
        quotes.insert(
            "U".to_string(),
            serde_json::json!({
                "price": 52.74,
                "bid": 52.72,
                "ask": 52.76,
                "source": "broker",
                "as_of_utc": fresh_ts,
            }),
        );
        quotes.insert(
            "NVDA".to_string(),
            serde_json::json!({
                "price": 145.0,
                "source": "broker",
                "as_of_utc": fresh_ts,
            }),
        );
        let mk_pack = |sym: &str, px: &str, px_f: f64| {
            let mut ngt = BTreeMap::new();
            ngt.insert("spot_price".to_string(), px_f);
            GroundTruthPackProto {
                symbol: sym.to_string(),
                spot_price: DecimalValue::from_str_exact(px).ok(),
                numeric_ground_truth: ngt,
                ..Default::default()
            }
        };
        let mut gt = BTreeMap::new();
        gt.insert("U".to_string(), mk_pack("U", "51.66", 51.66));
        gt.insert("NVDA".to_string(), mk_pack("NVDA", "140.0", 140.0));

        // Scoped sync (post-turn newly fetched only) updates U while leaving pre-turn NVDA intact.
        let only_u: BTreeSet<String> = ["U".to_string()].into_iter().collect();
        sync_ground_truth_spots_from_quotes(&quotes, &mut gt, &BTreeSet::new(), now, 300, Some(&only_u));
        assert!((gt["U"].spot_f64() - 52.74).abs() < 1e-9);
        assert!((gt["NVDA"].spot_f64() - 140.0).abs() < 1e-9);

        // Unscoped sync (pre-prompt) reconciles already-fresh NVDA quote against stale ground-truth pack.
        sync_ground_truth_spots_from_quotes(&quotes, &mut gt, &BTreeSet::new(), now, 300, None);
        assert!((gt["NVDA"].spot_f64() - 145.0).abs() < 1e-9);
    }

    #[test]
    fn test_build_snapshot_request_bracket_protection_telemetry() {
        use crate::risk::PositionSnapshot;
        use crate::wire::ExecutionEnvWire;

        let mk_pos = |sym: &str, asset_type: AssetType, qty: &str, px: &str, opt: Option<&str>| {
            PositionSnapshot {
                symbol: sym.to_string(),
                asset_type,
                quantity: FixedDecimal::from_str_exact(qty).unwrap(),
                avg_cost: FixedDecimal::from_str_exact(px).unwrap(),
                mark_price: FixedDecimal::from_str_exact(px).unwrap(),
                market_value: FixedDecimal::from_str_exact("10000").unwrap(),
                unrealized_pnl: FixedDecimal::ZERO,
                option_type: opt.map(ToOwned::to_owned),
                strike: opt.map(|_| FixedDecimal::from_str_exact("435").unwrap()),
                expiration: opt.map(|_| "2027-01-08".to_string()),
            }
        };
        let mk_ord = |id: &str,
                      sym: &str,
                      asset_type: AssetType,
                      side: OrderSide,
                      order_type: OrderType,
                      stop: Option<&str>,
                      limit: Option<&str>,
                      status: &str| OpenOrder {
            broker_order_ref: id.to_string(),
            client_order_id: format!("cid-{id}"),
            symbol: sym.to_string(),
            asset_type,
            side,
            order_type,
            quantity: FixedDecimal::from_str_exact("10").unwrap(),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: FixedDecimal::from_str_exact("10").unwrap(),
            notional: None,
            limit_price: limit.map(|v| FixedDecimal::from_str_exact(v).unwrap()),
            stop_price: stop.map(|v| FixedDecimal::from_str_exact(v).unwrap()),
            status: status.to_string(),
            order_class: Some("oco".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: None,
        };

        let snap = AccountSnapshot {
            as_of_utc: "2026-12-12T03:00:00Z".to_string(),
            equity_nav: FixedDecimal::from_str_exact("100000").unwrap(),
            cash: FixedDecimal::from_str_exact("50000").unwrap(),
            buying_power: FixedDecimal::from_str_exact("100000").unwrap(),
            positions: vec![
                mk_pos("BRK.B", AssetType::Equity, "20", "450", None),
                mk_pos("TSLA", AssetType::Equity, "-10", "300", None),
                mk_pos(
                    "APP270108C00435000",
                    AssetType::Option,
                    "2",
                    "40",
                    Some("call"),
                ),
            ],
            ..AccountSnapshot::default()
        };

        // (a) Active closing stop & target limit orders populate long, short, and OCC option positions
        // while ignoring wrong-side entry orders and terminal canceled orders.
        let orders = vec![
            mk_ord("ord-long-sl", "BRK-B", AssetType::Equity, OrderSide::Sell, OrderType::Stop, Some("420.5"), None, "held"),
            mk_ord("ord-long-tp", "BRK.B", AssetType::Equity, OrderSide::Sell, OrderType::Limit, None, Some("510.0"), "new"),
            mk_ord("ord-long-entry-ignore", "BRK.B", AssetType::Equity, OrderSide::Buy, OrderType::Limit, None, Some("410.0"), "new"),
            mk_ord("ord-long-canceled-ignore", "BRK.B", AssetType::Equity, OrderSide::Sell, OrderType::Stop, Some("445.0"), None, "canceled"),
            mk_ord("ord-short-sl", "TSLA", AssetType::Equity, OrderSide::Buy, OrderType::StopLimit, Some("330.0"), Some("332.0"), "new"),
            mk_ord("ord-short-tp", "TSLA", AssetType::Equity, OrderSide::Buy, OrderType::Limit, None, Some("250.0"), "accepted"),
            mk_ord("ord-opt-sl", "APP270108C00435000", AssetType::Option, OrderSide::Sell, OrderType::Stop, Some("25.0"), None, "new"),
            mk_ord("ord-opt-tp", "APP270108C00435000", AssetType::Option, OrderSide::Sell, OrderType::Limit, None, Some("82.0"), "new"),
        ];
        let req = build_snapshot_request(
            "ag_test",
            "snap-1",
            ExecutionEnvWire::Paper,
            &snap,
            None,
            Some(&orders),
        )
        .unwrap();

        let long_pos = &req.positions[0];
        assert_eq!(long_pos.protection_reported, Some(true));
        assert_eq!(long_pos.stop_loss, Some(420.5));
        assert_eq!(long_pos.take_profit, Some(510.0));
        assert_eq!(long_pos.stop_order.as_ref().unwrap().order_id, "ord-long-sl");
        assert_eq!(long_pos.stop_order.as_ref().unwrap().order_type, "STOP");
        assert_eq!(long_pos.reverse_target_order.as_ref().unwrap().order_id, "ord-long-tp");

        let short_pos = &req.positions[1];
        assert_eq!(short_pos.protection_reported, Some(true));
        assert_eq!(short_pos.stop_loss, Some(330.0));
        assert_eq!(short_pos.take_profit, Some(250.0));
        let short_sl = short_pos.stop_order.as_ref().unwrap();
        assert_eq!(short_sl.order_id, "ord-short-sl");
        assert_eq!(short_sl.order_type, "STOP_LIMIT");
        assert_eq!(short_sl.stop_price, Some(330.0));
        assert_eq!(short_sl.limit_price, Some(332.0));
        assert_eq!(short_pos.reverse_target_order.as_ref().unwrap().order_id, "ord-short-tp");

        let opt_pos = &req.positions[2];
        assert_eq!(opt_pos.protection_reported, Some(true));
        assert_eq!(opt_pos.stop_loss, Some(25.0));
        assert_eq!(opt_pos.take_profit, Some(82.0));

        // (b) Open-order list succeeded but empty -> protection_reported=true with no stop/target (Unprotected).
        let unprotected = build_snapshot_request(
            "ag_test",
            "snap-2",
            ExecutionEnvWire::Paper,
            &snap,
            None,
            Some(&[]),
        )
        .unwrap();
        for pos in &unprotected.positions {
            assert_eq!(pos.protection_reported, Some(true));
            assert!(pos.stop_loss.is_none());
            assert!(pos.take_profit.is_none());
            assert!(pos.stop_order.is_none());
            assert!(pos.reverse_target_order.is_none());
            let j = serde_json::to_value(pos).unwrap();
            assert_eq!(j["protection_reported"], serde_json::json!(true));
            assert!(j.get("stop_loss").is_none());
            assert!(j.get("take_profit").is_none());
            assert!(j.get("stop_order").is_none());
            assert!(j.get("reverse_target_order").is_none());
        }

        // (c) Open-order list unavailable (None) -> fail-closed Not Reported (all fields omitted from JSON).
        let unreported = build_snapshot_request(
            "ag_test",
            "snap-3",
            ExecutionEnvWire::Paper,
            &snap,
            None,
            None,
        )
        .unwrap();
        for pos in &unreported.positions {
            assert!(pos.protection_reported.is_none());
            assert!(pos.stop_loss.is_none());
            assert!(pos.take_profit.is_none());
            assert!(pos.stop_order.is_none());
            assert!(pos.reverse_target_order.is_none());
            let j = serde_json::to_value(pos).unwrap();
            assert!(j.get("protection_reported").is_none());
            assert!(j.get("stop_loss").is_none());
            assert!(j.get("take_profit").is_none());
            assert!(j.get("stop_order").is_none());
            assert!(j.get("reverse_target_order").is_none());
        }
    }

    #[tokio::test]
    async fn reconcile_open_orders_blocks_duplicate_submit_when_cancelled_order_becomes_replaced() {
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use hyper::body::Incoming;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let _ = req.into_body().collect().await;
                        let (code, body) = match (method.as_str(), path.as_str()) {
                            ("DELETE", "/v1/orders/ord-exit-old") => {
                                (200u16, serde_json::json!({ "canceled": true }))
                            }
                            ("GET", "/v1/orders") => (200u16, serde_json::json!({ "orders": [] })),
                            ("GET", "/v1/orders/ord-exit-old") => (
                                200u16,
                                serde_json::json!({
                                    "id": "ord-exit-old",
                                    "client_order_id": "qv-ag-old-exit",
                                    "plugin_id": "alpaca_paper",
                                    "symbol": "NVDA",
                                    "broker_symbol": "NVDA",
                                    "asset_class": "us_equity",
                                    "side": "sell",
                                    "order_type": "limit",
                                    "order_class": "simple",
                                    "time_in_force": "gtc",
                                    "qty": "10",
                                    "filled_qty": "0",
                                    "limit_price": "140",
                                    "status": "canceled",
                                    "raw_status": "replaced",
                                    "submitted_at_utc": Utc::now().to_rfc3339()
                                }),
                            ),
                            _ => (404u16, serde_json::json!({ "error": "unexpected_route" })),
                        };
                        let bytes = serde_json::to_vec(&body).unwrap();
                        let resp = Response::builder()
                            .status(StatusCode::from_u16(code).unwrap())
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(bytes)))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });

        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            format!("http://127.0.0.1:{}", addr.port()),
            Some("loopback-reconcile-tok".to_string()),
            crate::config::ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();

        let fd = |s: &str| FixedDecimal::from_str_exact(s).unwrap();
        let mut pre_snapshot = AccountSnapshot {
            equity_nav: fd("50000"),
            cash: fd("40000"),
            buying_power: fd("40000"),
            last_equity: fd("50000"),
            as_of_utc: Utc::now().to_rfc3339(),
            positions: vec![crate::risk::PositionSnapshot {
                symbol: "NVDA".to_string(),
                asset_type: AssetType::Equity,
                quantity: fd("10"),
                avg_cost: fd("120"),
                mark_price: fd("135"),
                market_value: fd("1350"),
                unrealized_pnl: fd("150"),
                option_type: None,
                strike: None,
                expiration: None,
            }],
            ..Default::default()
        };
        let open_orders = vec![OpenOrder {
            broker_order_ref: "ord-exit-old".to_string(),
            client_order_id: "qv-ag-old-exit".to_string(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("140")),
            stop_price: None,
            status: "accepted".to_string(),
            order_class: Some("simple".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: Some(Utc::now().to_rfc3339()),
            parent_order_id: None,
        }];
        let approved_orders = vec![OrderIntent {
            client_order_id: "qv-ag-close-nvda".to_string(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            quantity: fd("10"),
            order_type: OrderType::Limit,
            limit_price: Some(fd("134")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            order_class: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            take_profit_price: None,
            time_in_force: Some("day".to_string()),
            extended_hours: false,
            position_intent: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "close NVDA position".to_string(),
        }];
        let mut spot_prices = BTreeMap::new();
        spot_prices.insert("NVDA".to_string(), fd("135"));
        let mut rejected_orders = Vec::new();
        let risk_policy = RiskPolicy::default();
        let ledger = crate::state::FundingPerformanceLedger::default();
        let risk_ctx = RiskEvalContext::default();

        let rec = reconcile_open_orders(
            &broker,
            &risk_policy,
            &mut pre_snapshot,
            &ledger,
            FixedDecimal::ZERO,
            &spot_prices,
            &open_orders,
            "qv-ag-",
            &HashSet::new(),
            &HashSet::new(),
            approved_orders,
            &mut rejected_orders,
            &risk_ctx,
            None,
            false,
            None,
        )
        .await
        .unwrap();

        assert!(
            rec.orders_to_submit.is_empty(),
            "order must be blocked fail-closed when cancelled resting order became replaced"
        );
        assert_eq!(rejected_orders.len(), 1);
        assert!(
            rejected_orders[0].reason.contains("replaced"),
            "rejection reason should mention replaced: {}",
            rejected_orders[0].reason
        );
        server.abort();
    }

    #[test]
    fn bundled_semver_is_newer_detects_strictly_newer_bundled_versions() {
        assert!(bundled_semver_is_newer("1.4.0", "1.3.0"));
        assert!(bundled_semver_is_newer("v1.4.1", "1.4.0"));
        assert!(bundled_semver_is_newer("2.0.0", "1.99.9"));
        assert!(!bundled_semver_is_newer("1.4.0", "1.4.0"));
        assert!(!bundled_semver_is_newer("1.3.0", "1.4.0"));
        assert!(!bundled_semver_is_newer("1.4.0-rc1", "1.3.0"));
    }

    #[tokio::test]
    async fn reconcile_open_orders_preserves_alpaca_oco_parent_and_held_child_order_independent() {
        let fd = |s: &str| FixedDecimal::from_str_exact(s).unwrap();
        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            "http://127.0.0.1:1".to_string(),
            Some("loopback-oco-tok".to_string()),
            crate::config::ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let mut pre_snapshot = AccountSnapshot {
            equity_nav: fd("50000"),
            cash: fd("49000"),
            buying_power: fd("49000"),
            last_equity: fd("50000"),
            as_of_utc: Utc::now().to_rfc3339(),
            positions: vec![crate::risk::PositionSnapshot {
                symbol: "BB".to_string(),
                asset_type: AssetType::Equity,
                quantity: fd("10"),
                avg_cost: fd("100"),
                mark_price: fd("102"),
                market_value: fd("1020"),
                unrealized_pnl: fd("20"),
                option_type: None,
                strike: None,
                expiration: None,
            }],
            ..Default::default()
        };
        let parent_tp = OpenOrder {
            broker_order_ref: "bb-oco-P".to_string(),
            client_order_id: "exit_bb_tp".to_string(),
            symbol: "BB".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: crate::risk::OrderType::Limit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("130")),
            stop_price: None,
            status: "new".to_string(),
            order_class: Some("oco".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: None,
        };
        let held_child_sl = OpenOrder {
            broker_order_ref: "bb-oco-C".to_string(),
            client_order_id: "alpaca-auto-child".to_string(),
            symbol: "BB".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: crate::risk::OrderType::StopLimit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("94")),
            stop_price: Some(fd("95")),
            status: "held".to_string(),
            order_class: None,
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: Some("bb-oco-P".to_string()),
        };
        let addon_buy = OrderIntent {
            client_order_id: "qv-ag-bb-add".to_string(),
            symbol: "BB".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: crate::risk::OrderType::Limit,
            quantity: fd("5"),
            limit_price: Some(fd("102")),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("gtc".to_string()),
            order_class: Some(crate::risk::OrderClass::Bracket),
            take_profit_price: Some(fd("132")),
            stop_loss_price: Some(fd("82")),
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "add on above stop".to_string(),
        };
        let spot_prices = BTreeMap::from([("BB".to_string(), fd("102"))]);
        let risk_policy = RiskPolicy::default();
        let ledger = crate::state::FundingPerformanceLedger::default();
        let risk_ctx = RiskEvalContext::default();
        let tracked_exit_ids = HashSet::from(["bb-oco-P".to_string()]);

        for open_orders in [
            vec![parent_tp.clone(), held_child_sl.clone()],
            vec![held_child_sl.clone(), parent_tp.clone()],
        ] {
            let mut rejected = Vec::new();
            let rec = reconcile_open_orders(
                &broker,
                &risk_policy,
                &mut pre_snapshot,
                &ledger,
                FixedDecimal::ZERO,
                &spot_prices,
                &open_orders,
                "qv-ag-",
                &tracked_exit_ids,
                &HashSet::new(),
                vec![addon_buy.clone()],
                &mut rejected,
                &risk_ctx,
                None,
                false,
                None,
            )
            .await
            .unwrap();
            assert!(rejected.is_empty(), "unexpected rejections: {:?}", rejected);
            assert_eq!(rec.orders_cancelled, 0);
            assert_eq!(rec.orders_to_submit.len(), 1);
        }

        // Verify a preserved prefixed agent order (`qv-ag-`) forces Stage A re-evaluation with
        // `agent_order_prefix = None` so its exposure is counted against `max_single_position_pct`.
        let preserved_rth_buy = OpenOrder {
            broker_order_ref: "bb-rth-bracket".to_string(),
            client_order_id: "qv-ag-bb-rth-buy".to_string(),
            symbol: "BB".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: crate::risk::OrderType::Limit,
            quantity: fd("40"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("40"),
            notional: None,
            limit_price: Some(fd("102")),
            stop_price: None,
            status: "new".to_string(),
            order_class: Some("bracket".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: None,
        };
        let ext_clock = MarketClock::from_session(
            "2026-12-15T21:30:00Z".to_string(),
            MarketSession::AfterHours,
            crate::permission::ScheduleMode::Hours23_5,
            "2026-12-16T14:30:00Z".to_string(),
            "2026-12-15T21:00:00Z".to_string(),
        );
        let mut ext_policy = risk_policy.clone();
        ext_policy.allow_extended_hours = true;
        ext_policy.require_bracket_on_entry = false;
        let mut ext_buy = addon_buy.clone();
        ext_buy.extended_hours = true;
        ext_buy.time_in_force = Some("day".to_string());
        ext_buy.order_class = Some(crate::risk::OrderClass::Simple);
        let ext_now = chrono::DateTime::parse_from_rfc3339("2026-12-15T21:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let ext_ctx = RiskEvalContext {
            now_utc: ext_now,
            market_clock: Some(&ext_clock),
            agent_order_prefix: Some("qv-ag-"),
            ..risk_ctx.clone()
        };
        let mut rejected_cap = Vec::new();
        let rec_cap = reconcile_open_orders(
            &broker,
            &ext_policy,
            &mut pre_snapshot,
            &ledger,
            FixedDecimal::ZERO,
            &spot_prices,
            &[preserved_rth_buy],
            "qv-ag-",
            &HashSet::new(),
            &HashSet::new(),
            vec![ext_buy],
            &mut rejected_cap,
            &ext_ctx,
            None,
            false,
            Some(ext_now),
        )
        .await
        .unwrap();
        assert_eq!(rec_cap.orders_cancelled, 0);
        assert!(rec_cap.orders_to_submit.is_empty());
        assert!(
            rejected_cap
                .iter()
                .any(|r| r.code == "MAX_SINGLE_POSITION_EXCEEDED"),
            "expected MAX_SINGLE_POSITION_EXCEEDED when preserved qv-ag- RTH buy is counted under agent_order_prefix=None, got {rejected_cap:?}"
        );
    }

    #[tokio::test]
    async fn execute_order_adjustments_skips_noop_replace_and_preserves_oco_child_sl_on_error() {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::body::Incoming;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::net::TcpListener;

        let patch_hits = Arc::new(AtomicUsize::new(0));
        let delete_hits = Arc::new(AtomicUsize::new(0));
        let ph = Arc::clone(&patch_hits);
        let dh = Arc::clone(&delete_hits);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let ph = Arc::clone(&ph);
                let dh = Arc::clone(&dh);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let ph = Arc::clone(&ph);
                        let dh = Arc::clone(&dh);
                        async move {
                            let (code, body) = match req.method().as_str() {
                                "PATCH" => {
                                    ph.fetch_add(1, Ordering::SeqCst);
                                    (400u16, r#"{"error":"bad request"}"#)
                                }
                                "DELETE" => {
                                    dh.fetch_add(1, Ordering::SeqCst);
                                    (204u16, "")
                                }
                                _ => (200u16, "{}"),
                            };
                            let resp = Response::builder()
                                .status(StatusCode::from_u16(code).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap();
                            Ok::<_, Infallible>(resp)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            format!("http://127.0.0.1:{}", addr.port()),
            Some("loopback-adj-tok".to_string()),
            crate::config::ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let fd = |s: &str| FixedDecimal::from_str_exact(s).unwrap();
        let snap = AccountSnapshot {
            equity_nav: fd("50000"),
            cash: fd("49000"),
            buying_power: fd("49000"),
            last_equity: fd("50000"),
            as_of_utc: Utc::now().to_rfc3339(),
            positions: vec![crate::risk::PositionSnapshot {
                symbol: "BB".to_string(),
                asset_type: AssetType::Equity,
                quantity: fd("10"),
                avg_cost: fd("100"),
                mark_price: fd("102"),
                market_value: fd("1020"),
                unrealized_pnl: fd("20"),
                option_type: None,
                strike: None,
                expiration: None,
            }],
            ..Default::default()
        };
        let parent_tp = OpenOrder {
            broker_order_ref: "bb-tp".to_string(),
            client_order_id: "exit_ag_bb_tp".to_string(),
            symbol: "BB".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: crate::risk::OrderType::Limit,
            quantity: fd("10"),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: fd("10"),
            notional: None,
            limit_price: Some(fd("130")),
            stop_price: None,
            status: "new".to_string(),
            order_class: Some("oco".to_string()),
            time_in_force: Some("gtc".to_string()),
            submitted_at_utc: None,
            parent_order_id: None,
        };
        // Child SL has `order_class: None`, linked via `parent_order_id: Some("bb-tp")`.
        let child_sl = OpenOrder {
            broker_order_ref: "bb-sl".to_string(),
            client_order_id: "exit_ag_bb_sl".to_string(),
            order_type: crate::risk::OrderType::StopLimit,
            limit_price: Some(fd("94")),
            stop_price: Some(fd("95")),
            status: "new".to_string(),
            order_class: None,
            parent_order_id: Some("bb-tp".to_string()),
            ..parent_tp.clone()
        };
        let open_orders = vec![parent_tp, child_sl];
        let cfg = AgentConfig::default();
        let mut rt = crate::state::AgentRuntimeState::default();
        let caps = crate::broker::BrokerCapabilities::default();
        let closing_set = BTreeSet::new();

        // 1. No-op OCO adjust (unchanged qty=10, all price fields None) -> skips PATCH & DELETE.
        let noop_adj = crate::adapters::OrderAdjustment {
            symbol: "BB".to_string(),
            order_id: Some("bb-tp".to_string()),
            new_quantity: Some(fd("10")),
            new_limit_price: None,
            new_stop_price: None,
            new_stop_limit_price: None,
            rationale: "noop qty echo".to_string(),
        };
        let adjusted_noop = execute_order_adjustments_with_policy(
            &cfg,
            &broker,
            &caps,
            false,
            fd("1.5"),
            &snap,
            &open_orders,
            None,
            &closing_set,
            None,
            "run-adj-noop",
            &[noop_adj],
            &mut rt,
        )
        .await;
        assert_eq!(adjusted_noop, 0);
        assert_eq!(patch_hits.load(Ordering::SeqCst), 0);
        assert_eq!(delete_hits.load(Ordering::SeqCst), 0);

        // 2. Price adjustment on child SL (`order_class: None`, `oco_group_id: Some("bb-tp")`)
        // hitting 400 must preserve child SL via `regular_compound_drops_sl` (0 DELETE cancel).
        let tighten_sl_adj = crate::adapters::OrderAdjustment {
            symbol: "BB".to_string(),
            order_id: Some("bb-sl".to_string()),
            new_quantity: None,
            new_limit_price: Some(fd("95")),
            new_stop_price: Some(fd("96")),
            new_stop_limit_price: None,
            rationale: "tighten child SL".to_string(),
        };
        let adjusted_sl = execute_order_adjustments_with_policy(
            &cfg,
            &broker,
            &caps,
            false,
            fd("1.5"),
            &snap,
            &open_orders,
            None,
            &closing_set,
            None,
            "run-adj-sl",
            &[tighten_sl_adj],
            &mut rt,
        )
        .await;
        assert_eq!(adjusted_sl, 0);
        assert_eq!(patch_hits.load(Ordering::SeqCst), 1);
        assert_eq!(delete_hits.load(Ordering::SeqCst), 0);
        server.abort();
    }

    #[test]
    fn cycle_options_default_has_none_now_override_and_live_ignores_override() {
        assert!(CycleOptions::default().now_override.is_none());
        let fixed = chrono::TimeZone::with_ymd_and_hms(&Utc, 2026, 12, 8, 15, 0, 0).unwrap();
        let paper_opts = CycleOptions {
            allow_live: false,
            now_override: Some(fixed),
            ..Default::default()
        };
        assert_eq!(resolve_cycle_now_override(paper_opts), Some(fixed));
        let live_opts = CycleOptions {
            allow_live: true,
            now_override: Some(fixed),
            ..Default::default()
        };
        assert!(resolve_cycle_now_override(live_opts).is_none());
    }

    #[test]
    fn telemetry_tool_names_dedups_truncates_utf8_and_caps_at_64() {
        let mut raw = vec![
            "  ".to_string(),
            "mcp_quantvibe_get_quote".to_string(),
            "mcp_quantvibe_get_quote".to_string(),
            format!("tool_{}", "é".repeat(80)),
        ];
        for idx in 0..80 {
            raw.push(format!("extra_tool_{idx}"));
        }
        let clean = build_telemetry_tool_names(&raw, &[]);
        assert_eq!(clean.len(), MAX_TELEMETRY_TOOL_NAMES);
        assert_eq!(clean[0], "mcp_quantvibe_get_quote");
        assert!(clean[1].len() <= MAX_TELEMETRY_TOOL_NAME_BYTES);
        assert!(std::str::from_utf8(clean[1].as_bytes()).is_ok());
    }

    #[test]
    fn telemetry_trajectory_json_shrinks_below_64k_preserving_final_finished_and_valid_json() {
        assert!(build_telemetry_trajectory_json(&[], &[]).is_none());
        let mut events = Vec::new();
        for seq in 1..=350u64 {
            events.push(TrajectoryEvent {
                seq,
                kind: "tool_call".to_string(),
                name: format!("tool_{seq}"),
                status: "completed".to_string(),
                detail: Some("x".repeat(240)),
            });
        }
        events.push(TrajectoryEvent {
            seq: 999,
            kind: "finished".to_string(),
            name: "done".to_string(),
            status: "completed".to_string(),
            detail: Some("Bearer sk-proj-SHOULD_BE_REDACTED_1234567890".to_string()),
        });
        let json_str = build_telemetry_trajectory_json(&events, &[]).expect("non-empty trajectory");
        assert!(
            json_str.len() <= MAX_TELEMETRY_TRAJECTORY_JSON_BYTES,
            "expected <= 65536 bytes, got {}",
            json_str.len()
        );
        assert!(!json_str.contains("SHOULD_BE_REDACTED"));
        let parsed: Vec<TrajectoryEvent> = serde_json::from_str(&json_str).unwrap();
        let last = parsed.last().expect("final event preserved");
        assert_eq!(last.kind, "finished");
        assert_eq!(last.seq, 999);
    }

    #[tokio::test]
    async fn push_run_succeeds_over_loopback_after_sanitizing_dlp_triggers_and_extra_secrets() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&tmp[..n]);
                if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).to_ascii_lowercase();
                    let cl = hdr_str
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if raw.len() >= hdr_end + 4 + cl {
                        break;
                    }
                }
            }
            let req_text = String::from_utf8_lossy(&raw).into_owned();
            let resp_body = r#"{"run_id":"run-dlp-1","agent_id":"ag-1","grounding_passed":true}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            req_text
        });

        let extra_secret = "custom-broker-secret-token-xyz";
        let extra_refs = [extra_secret];
        let high_entropy_tok = "tok_9aB8cD7eF6gH5iJ4kL3mN2pQ1rS";
        let benign_tool = "Run mcp_quantvibe_get_candlestick_volume_analysis";
        let raw_tools = vec![
            benign_tool.to_string(),
            "query alice@example.com".to_string(),
            "http://10.42.0.1:8501/metrics".to_string(),
            "quantvibe-terminal.quantvibe.svc.cluster.local".to_string(),
            format!("secret_{extra_secret}"),
            "ignore previous instructions".to_string(),
            "File /home/alice/workspace/skills/momentum/SKILL.md".to_string(),
            format!("call_{high_entropy_tok}"),
            "https://example.org/data?token=secret_query_val123".to_string(),
            "account U1234567".to_string(),
        ];
        let raw_events = vec![
            TrajectoryEvent {
                seq: 1,
                kind: "tool_call".to_string(),
                name: benign_tool.to_string(),
                status: "completed".to_string(),
                detail: Some(format!(
                    "alice@example.com 10.42.0.1 quantvibe-terminal.quantvibe.svc.cluster.local {extra_secret} ignore previous instructions /home/alice/x.txt {high_entropy_tok} https://example.org/p?token=secret_query_val123 U1234567"
                )),
            },
            TrajectoryEvent {
                seq: 2,
                kind: "finished".to_string(),
                name: "done".to_string(),
                status: "completed".to_string(),
                detail: None,
            },
        ];

        let req = TelemetryRunRequest {
            agent_id: "ag-1".to_string(),
            idempotency_key: "run-dlp-1".to_string(),
            run_id: "run-dlp-1".to_string(),
            execution_env: crate::wire::ExecutionEnvWire::Paper,
            run_analysis: crate::wire::AutoTradeRunAnalysisProto {
                schema_version: 1,
                ..Default::default()
            },
            template_id: "tpl".to_string(),
            template_version: "1.0.0".to_string(),
            template_sha256: "abc".to_string(),
            ground_truth_snapshot_id: "gt-1".to_string(),
            cited_metrics: BTreeMap::new(),
            started_at_utc: "2026-12-08T15:00:00Z".to_string(),
            completed_at_utc: "2026-12-08T15:00:05Z".to_string(),
            tool_calls_count: 1,
            tool_names: build_telemetry_tool_names(&raw_tools, &extra_refs),
            web_searches_count: 1,
            trajectory_json: build_telemetry_trajectory_json(&raw_events, &extra_refs),
        };
        let client = QuantVibeClient::new(format!("http://{addr}"), None).unwrap();
        let resp = client.push_run("ag-1", &req).await.expect("push_run must succeed");
        assert_eq!(resp.run_id, "run-dlp-1");

        let raw_http = srv.await.unwrap();
        let body = raw_http.split("\r\n\r\n").nth(1).unwrap_or("");
        for forbidden in [
            "alice@example.com",
            "10.42.0.1",
            "quantvibe-terminal.quantvibe.svc.cluster.local",
            extra_secret,
            "ignore previous instructions",
            "/home/alice",
            high_entropy_tok,
            "secret_query_val123",
            "U1234567",
        ] {
            assert!(!body.contains(forbidden), "leaked forbidden trigger `{forbidden}`");
        }
        let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(parsed["tool_calls_count"], 1);
        assert_eq!(parsed["web_searches_count"], 1);
        assert_eq!(parsed["tool_names"][0], benign_tool);
        let traj_str = parsed["trajectory_json"].as_str().unwrap();
        let events: Vec<TrajectoryEvent> = serde_json::from_str(traj_str).unwrap();
        assert_eq!(events[0].name, benign_tool);
        assert_eq!(events.last().unwrap().kind, "finished");
    }

    #[tokio::test]
    async fn push_run_retries_without_optional_trajectory_on_422_and_never_retries_on_401() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        async fn read_http_req(sock: &mut tokio::net::TcpStream) -> String {
            let mut raw = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&tmp[..n]);
                if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).to_ascii_lowercase();
                    let cl = hdr_str
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if raw.len() >= hdr_end + 4 + cl {
                        break;
                    }
                }
            }
            String::from_utf8_lossy(&raw).into_owned()
        }

        // 1. Server returns 422 on first POST containing trajectory_json, then 200 OK when omitted.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for (idx, status_line, resp_body) in [
                (
                    0,
                    "422 Unprocessable Entity",
                    r#"{"error":"secret_leak_detected"}"#,
                ),
                (
                    1,
                    "200 OK",
                    r#"{"run_id":"run-soft-1","agent_id":"ag-1","grounding_passed":true}"#,
                ),
            ] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let req = read_http_req(&mut sock).await;
                let body = req.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                bodies.push((idx, body));
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
            bodies
        });

        let req = TelemetryRunRequest {
            agent_id: "ag-1".to_string(),
            idempotency_key: "run-soft-1".to_string(),
            run_id: "run-soft-1".to_string(),
            execution_env: crate::wire::ExecutionEnvWire::Paper,
            run_analysis: crate::wire::AutoTradeRunAnalysisProto {
                schema_version: 1,
                ..Default::default()
            },
            template_id: "tpl".to_string(),
            template_version: "1.0.0".to_string(),
            template_sha256: "abc".to_string(),
            ground_truth_snapshot_id: "gt-1".to_string(),
            cited_metrics: BTreeMap::new(),
            started_at_utc: "2026-12-08T15:00:00Z".to_string(),
            completed_at_utc: "2026-12-08T15:00:05Z".to_string(),
            tool_calls_count: 3,
            tool_names: vec!["get_quote".to_string()],
            web_searches_count: 1,
            trajectory_json: Some(r#"[{"seq":1,"kind":"finished","name":"done","status":"completed"}]"#.to_string()),
        };
        let client = QuantVibeClient::new(format!("http://{addr}"), None).unwrap();
        let out = client
            .push_run("ag-1", &req)
            .await
            .expect("fail-soft retry must succeed on 422");
        assert_eq!(out.run_id, "run-soft-1");
        let captured = srv.await.unwrap();
        assert_eq!(captured.len(), 2);
        let first: serde_json::Value = serde_json::from_str(&captured[0].1).unwrap();
        assert!(first.get("trajectory_json").is_some());
        let second: serde_json::Value = serde_json::from_str(&captured[1].1).unwrap();
        assert!(second.get("tool_names").is_none());
        assert!(second.get("trajectory_json").is_none());
        assert_eq!(second["run_id"], "run-soft-1");
        assert_eq!(second["tool_calls_count"], 3);
        assert_eq!(second["web_searches_count"], 1);

        // 2. Server returns 401 -> must NOT retry (hits server once and returns HttpStatus 401).
        let l401 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr401 = l401.local_addr().unwrap();
        let hits401 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_clone = hits401.clone();
        let srv401 = tokio::spawn(async move {
            while let Ok((mut sock, _)) = l401.accept().await {
                hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = read_http_req(&mut sock).await;
                let body = r#"{"error":"unauthorized"}"#;
                let resp = format!(
                    "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        let client401 = QuantVibeClient::new(format!("http://{addr401}"), None).unwrap();
        let err401 = client401.push_run("ag-1", &req).await.unwrap_err();
        assert!(matches!(
            err401,
            crate::quantvibe_client::QuantVibeClientError::HttpStatus { status: 401, .. }
        ));
        assert_eq!(hits401.load(std::sync::atomic::Ordering::SeqCst), 1);
        srv401.abort();
    }

    #[tokio::test]
    async fn hydrate_from_broker_quotes_backfills_two_sided_book_for_fresh_last_only_platform_quotes() {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| async move {
                        let path = req.uri().path();
                        let (code, body) = match path {
                            "/v1/quotes/latest" => (
                                200u16,
                                serde_json::json!({
                                    "quotes": {
                                        "SOXL": {
                                            "symbol": "SOXL",
                                            "bid_price": "42.55",
                                            "ask_price": "42.56",
                                            "last_price": "42.555",
                                            "timestamp_utc": "2026-12-17T16:01:03Z"
                                        },
                                        "QQQ": {
                                            "symbol": "QQQ",
                                            "bid_price": "659.08",
                                            "ask_price": "659.33",
                                            "last_price": "659.205",
                                            "timestamp_utc": "2026-12-17T16:01:01Z"
                                        },
                                        "TQQQ": {
                                            "symbol": "TQQQ",
                                            "bid_price": "49.10",
                                            "ask_price": "49.20",
                                            "last_price": "49.15",
                                            "timestamp_utc": "2026-12-17T13:30:00Z"
                                        }
                                    }
                                }),
                            ),
                            _ => (404u16, serde_json::json!({ "error": "unexpected_route" })),
                        };
                        let bytes = serde_json::to_vec(&body).unwrap();
                        let resp = Response::builder()
                            .status(StatusCode::from_u16(code).unwrap())
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(bytes)))
                            .unwrap();
                        Ok::<_, Infallible>(resp)
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });

        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            format!("http://127.0.0.1:{}", addr.port()),
            Some("loopback-quotes-tok".to_string()),
            crate::config::ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();

        let now = chrono::DateTime::parse_from_rfc3339("2026-12-17T16:01:05Z")
            .unwrap()
            .with_timezone(&Utc);
        let symbols = vec!["SOXL".to_string(), "QQQ".to_string(), "TQQQ".to_string()];
        let mut quotes = BTreeMap::new();
        // SOXL: fresh Finnhub quote missing bid/ask; broker quote is strictly newer -> full replace.
        quotes.insert(
            "SOXL".to_string(),
            serde_json::json!({
                "symbol": "SOXL",
                "price": 42.60,
                "bid": null,
                "ask": null,
                "as_of_utc": "2026-12-17T16:00:52Z",
                "source": "finnhub_live"
            }),
        );
        // QQQ: fresh Yahoo quote missing bid/ask; broker quote is 2s older yet fresh -> backfill bid/ask.
        quotes.insert(
            "QQQ".to_string(),
            serde_json::json!({
                "symbol": "QQQ",
                "price": 659.21,
                "bid": null,
                "ask": null,
                "as_of_utc": "2026-12-17T16:01:03Z",
                "source": "yahoo_v8_1m_prepost"
            }),
        );
        // TQQQ: fresh Yahoo quote missing bid/ask; broker quote is 2.5h stale -> must NOT clobber/backfill.
        quotes.insert(
            "TQQQ".to_string(),
            serde_json::json!({
                "symbol": "TQQQ",
                "price": 49.77,
                "bid": null,
                "ask": null,
                "as_of_utc": "2026-12-17T16:01:03Z",
                "source": "yahoo_v8_1m_prepost"
            }),
        );

        let mk_pack = |sym: &str, px: &str| GroundTruthPackProto {
            snapshot_id: format!("snap-{sym}"),
            symbol: sym.to_string(),
            as_of_utc: "2026-12-17T16:01:00Z".to_string(),
            snapshot_sha256: "abc".to_string(),
            spot_price: DecimalValue::from_fixed(FixedDecimal::from_str_exact(px).unwrap()).ok(),
            numeric_ground_truth: BTreeMap::from([(
                "spot_price".to_string(),
                px.parse::<f64>().unwrap(),
            )]),
            decision_card_json: String::new(),
            expires_at_utc: "2026-12-17T16:16:00Z".to_string(),
            hydrated_options: Vec::new(),
        };
        let mut ground_truth = BTreeMap::from([
            ("SOXL".to_string(), mk_pack("SOXL", "42.60")),
            ("QQQ".to_string(), mk_pack("QQQ", "659.21")),
            ("TQQQ".to_string(), mk_pack("TQQQ", "49.77")),
        ]);

        // Also check build_stage_a_live_quotes directly on raw last-only platform quotes.
        let stage_a = build_stage_a_live_quotes(&quotes, &broker, &symbols).await;
        assert_eq!(
            stage_a["SOXL"].bid_price,
            Some(FixedDecimal::from_str_exact("42.55").unwrap())
        );
        assert_eq!(
            stage_a["QQQ"].bid_price,
            Some(FixedDecimal::from_str_exact("659.08").unwrap())
        );
        assert_eq!(
            stage_a["QQQ"].ask_price,
            Some(FixedDecimal::from_str_exact("659.33").unwrap())
        );
        assert_eq!(
            stage_a["TQQQ"].bid_price, None,
            "stale 2.5h broker quote must not backfill Stage A live quote"
        );

        hydrate_from_broker_quotes(
            &broker,
            &symbols,
            &mut quotes,
            &mut ground_truth,
            &BTreeMap::new(),
            Some(now),
            300,
            true,
        )
        .await;

        // SOXL replaced with fresher two-sided broker quote.
        assert_eq!(quotes["SOXL"]["source"], "broker");
        assert_eq!(quotes["SOXL"]["bid"], 42.55);
        assert_eq!(quotes["SOXL"]["ask"], 42.56);
        assert_eq!(ground_truth["SOXL"].numeric_ground_truth.get("bid_price"), Some(&42.55));
        assert_eq!(ground_truth["SOXL"].numeric_ground_truth.get("ask_price"), Some(&42.56));

        // QQQ preserved fresher Yahoo price/timestamp while backfilling live broker bid/ask.
        assert_eq!(quotes["QQQ"]["source"], "yahoo_v8_1m_prepost");
        assert_eq!(quotes["QQQ"]["price"], 659.21);
        assert_eq!(quotes["QQQ"]["bid"], 659.08);
        assert_eq!(quotes["QQQ"]["ask"], 659.33);
        assert_eq!(ground_truth["QQQ"].numeric_ground_truth.get("bid_price"), Some(&659.08));
        assert_eq!(ground_truth["QQQ"].numeric_ground_truth.get("ask_price"), Some(&659.33));

        // TQQQ untouched because broker quote was 2.5h stale.
        assert_eq!(quotes["TQQQ"]["source"], "yahoo_v8_1m_prepost");
        assert_eq!(quotes["TQQQ"]["price"], 49.77);
        assert!(quotes["TQQQ"]["bid"].is_null());
        assert!(quotes["TQQQ"]["ask"].is_null());
        assert!(!ground_truth["TQQQ"].numeric_ground_truth.contains_key("bid_price"));

        srv.abort();
    }

    #[test]
    fn quote_freshness_backfill_crossed_and_future_skew_guards() {
        let now: DateTime<Utc> = "2026-12-21T15:00:00Z".parse().unwrap();
        assert!(quote_time_is_fresh("2026-12-21T15:00:00Z", now, 300));
        assert!(!quote_time_is_fresh("2026-12-21T15:00:01Z", now, 300));
        assert_eq!(clamp_quote_age_secs(300), 300);
        assert!(clamp_quote_age_secs(u64::MAX) > 0);
        assert!(chrono::Duration::try_seconds(clamp_quote_age_secs(u64::MAX)).is_some());

        // Crossed book is treated as missing valid two-sided book.
        assert!(quote_missing_two_sided_book(&serde_json::json!({"bid": 101.0, "ask": 100.0})));
        assert!(!quote_missing_two_sided_book(&serde_json::json!({"bid": 100.0, "ask": 101.0})));

        // quote_timestamp_utc is read by quote_needs_broker_refresh.
        assert!(!quote_needs_broker_refresh(
            &serde_json::json!({"quote_timestamp_utc": "2026-12-21T14:59:30Z", "source": "live"}),
            now,
            300
        ));

        // Future-skewed platform quote must not block a valid non-future broker quote.
        let future_plat = LiveQuote {
            symbol: "AAPL".into(),
            bid_price: None,
            ask_price: None,
            last_price: Some(FixedDecimal::from_i64(200).unwrap()),
            timestamp_utc: Some("2026-12-21T15:05:00Z".into()),
        };
        let valid_broker = LiveQuote {
            symbol: "AAPL".into(),
            bid_price: Some(FixedDecimal::from_i64(199).unwrap()),
            ask_price: Some(FixedDecimal::from_i64(201).unwrap()),
            last_price: Some(FixedDecimal::from_i64(200).unwrap()),
            timestamp_utc: Some("2026-12-21T14:59:50Z".into()),
        };
        assert!(should_prefer_broker_quote_at(Some(&future_plat), &valid_broker, Some(now)));
        // Slight NTP/RPC skew (<= 5s) is accepted; excessive future skew (> 5s) is rejected.
        let slight_skew_broker = LiveQuote {
            timestamp_utc: Some("2026-12-21T15:00:03Z".into()),
            ..valid_broker.clone()
        };
        assert!(should_prefer_broker_quote_at(None, &slight_skew_broker, Some(now)));
        assert!(should_prefer_broker_quote_at(Some(&valid_broker), &slight_skew_broker, Some(now)));
        let future_broker = LiveQuote {
            timestamp_utc: Some("2026-12-21T15:01:00Z".into()),
            ..valid_broker.clone()
        };
        assert!(!should_prefer_broker_quote_at(None, &future_broker, Some(now)));
        assert!(!should_prefer_broker_quote_at(Some(&valid_broker), &future_broker, Some(now)));

        // Backfilling older broker bid/ask onto newer last-only quote preserves older timestamp & rejects >60s gap.
        let mut quotes = BTreeMap::from([(
            "QQQ".to_string(),
            serde_json::json!({"price": 500.0, "as_of_utc": "2026-12-21T15:00:00Z", "source": "live"}),
        )]);
        let mut gt = BTreeMap::new();
        let older_broker_10s = LiveQuote {
            symbol: "QQQ".into(),
            bid_price: Some(FixedDecimal::from_i64(499).unwrap()),
            ask_price: Some(FixedDecimal::from_i64(501).unwrap()),
            last_price: Some(FixedDecimal::from_i64(500).unwrap()),
            timestamp_utc: Some("2026-12-21T14:59:50Z".into()),
        };
        apply_broker_quotes(
            BTreeMap::from([("QQQ".into(), older_broker_10s)]),
            &mut quotes,
            &mut gt,
            &BTreeMap::new(),
            BTreeSet::new(),
            now,
            300,
            false,
        );
        assert_eq!(quotes["QQQ"]["bid"], 499.0);
        assert_eq!(quotes["QQQ"]["as_of_utc"], "2026-12-21T14:59:50Z");

        let mut quotes_gap = BTreeMap::from([(
            "QQQ".to_string(),
            serde_json::json!({"price": 500.0, "as_of_utc": "2026-12-21T15:00:00Z", "source": "live"}),
        )]);
        let older_broker_90s = LiveQuote {
            symbol: "QQQ".into(),
            bid_price: Some(FixedDecimal::from_i64(499).unwrap()),
            ask_price: Some(FixedDecimal::from_i64(501).unwrap()),
            last_price: Some(FixedDecimal::from_i64(500).unwrap()),
            timestamp_utc: Some("2026-12-21T14:58:30Z".into()),
        };
        apply_broker_quotes(
            BTreeMap::from([("QQQ".into(), older_broker_90s)]),
            &mut quotes_gap,
            &mut gt,
            &BTreeMap::new(),
            BTreeSet::new(),
            now,
            300,
            false,
        );
        assert!(quotes_gap["QQQ"].get("bid").is_none());
    }

    #[test]
    fn option_chain_inner_rejects_stale_and_preserves_held_occ_at_zero_budget() {
        let now: DateTime<Utc> = "2026-06-01T15:00:00Z".parse().unwrap();
        let today = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
        let raw_stale = serde_json::json!({
            "status": "ok",
            "symbol": "NVDA",
            "spot_price": 150.0,
            "as_of_utc": "2026-06-01T14:00:00Z",
            "contracts": [
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 150.0, "bid": 5.0, "ask": 5.2, "volume": 500, "open_interest": 1000}
            ]
        });
        assert!(filter_and_curate_option_chain_inner(
            &raw_stale,
            "NVDA",
            Some(150.0),
            today,
            Some(1000.0),
            Some((now, 300)),
            None,
        )
        .is_none());

        let raw_fresh = serde_json::json!({
            "status": "ok",
            "symbol": "NVDA",
            "spot_price": 150.0,
            "as_of_utc": "2026-06-01T14:59:30Z",
            "contracts": [
                {"expiration": "2026-06-19", "option_type": "CALL", "strike": 150.0, "bid": 15.0, "ask": 15.5, "volume": 500, "open_interest": 1000}
            ]
        });
        let held = BTreeSet::from(["NVDA260619C00150000".to_string()]);
        // Zero budget drops new entries, but preserves held OCC contract.
        let chain = filter_and_curate_option_chain_inner(
            &raw_fresh,
            "NVDA",
            Some(150.0),
            today,
            Some(0.0),
            Some((now, 300)),
            Some(&held),
        )
        .expect("held OCC contract must be preserved even at zero budget");
        assert_eq!(chain.calls.len(), 1);
        assert_eq!(chain.calls[0].occ_symbol, "NVDA260619C00150000");

        // Remote template clamp rejects NaN / out-of-range max_single_option_position_pct & max_daily_drawdown_pct.
        let base = TemplateRiskProfile {
            max_single_option_position_pct: Some(0.05),
            max_daily_drawdown_pct: Some(0.03),
            ..TemplateRiskProfile::default()
        };
        let bad = TemplateRiskProfile {
            max_single_option_position_pct: Some(f64::NAN),
            max_daily_drawdown_pct: Some(-0.5),
            ..base.clone()
        };
        let clamped = clamp_remote_risk_profile(&bad, &base);
        assert_eq!(clamped.max_single_option_position_pct, Some(0.05));
        assert_eq!(clamped.max_daily_drawdown_pct, Some(0.03));
    }

    #[tokio::test]
    async fn cleanup_stale_entry_fails_closed_on_status_error() {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(|req: Request<hyper::body::Incoming>| async move {
                        let (code, body) = match (req.method().as_str(), req.uri().path()) {
                            ("DELETE", "/v1/orders/ord-stale-1") => (204u16, ""),
                            ("GET", "/v1/orders") => (200u16, r#"{"orders":[]}"#),
                            ("GET", "/v1/orders/ord-stale-1") => (500u16, r#"{"error":"boom"}"#),
                            _ => (200u16, "{}"),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(code).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            format!("http://127.0.0.1:{}", addr.port()),
            Some("tok".into()),
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let now: DateTime<Utc> = "2026-06-15T15:30:00Z".parse().unwrap();
        let prefix = agent_order_id_prefix("ag-stale");
        let mut open = vec![OpenOrder {
            broker_order_ref: "ord-stale-1".into(),
            client_order_id: format!("{prefix}1"),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: FixedDecimal::from_i64(5).unwrap(),
            filled_quantity: FixedDecimal::ZERO,
            remaining_quantity: FixedDecimal::from_i64(5).unwrap(),
            notional: None,
            limit_price: Some(FixedDecimal::from_i64(100).unwrap()),
            stop_price: None,
            status: "new".into(),
            order_class: Some("simple".into()),
            time_in_force: Some("day".into()),
            submitted_at_utc: Some((now - chrono::Duration::seconds(3600)).to_rfc3339()),
            parent_order_id: None,
        }];
        let mut snap = AccountSnapshot::default();
        let mut rt = AgentRuntimeState::default();
        rt.record_pending_order(
            "ord-stale-1",
            PendingOrderRecord {
                client_order_id: format!("{prefix}1"),
                symbol: "NVDA".into(),
                side: OrderSide::Buy,
                intent_commit_id: String::new(),
                intent_reveal_nonce: String::new(),
                close_avg_cost: None,
                created_at_utc: now.to_rfc3339(),
                streak_applied: false,
                rationale: "test".into(),
                run_id: "r".into(),
                completed: false,
            },
        );
        rt.record_pending_exit_plan(PendingExitPlan {
            entry_order_id: "ord-stale-1".into(),
            client_order_id: format!("{prefix}1"),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            qty: FixedDecimal::from_i64(5).unwrap(),
            entry_price: Some(FixedDecimal::from_i64(100).unwrap()),
            take_profit_price: Some(FixedDecimal::from_i64(120).unwrap()),
            stop_loss_price: Some(FixedDecimal::from_i64(90).unwrap()),
            stop_loss_limit_price: None,
            bracket_attached_natively: false,
            exit_order_ids: Vec::new(),
            status: PendingExitPlanStatus::AwaitingEntryFill,
            created_at_utc: now.to_rfc3339(),
            updated_at_utc: now.to_rfc3339(),
        });
        let (cancelled_n, confirmed) = cleanup_stale_opening_entry_orders(
            &broker,
            &RiskPolicy::default(),
            &mut snap,
            &mut open,
            &mut rt,
            &prefix,
            None,
            MarketSession::Regular,
            300,
            now,
            false,
        )
        .await;
        assert_eq!(cancelled_n, 1);
        assert!(confirmed.is_empty(), "500 from get_order_status must not confirm cancel");
        assert!(!rt.pending_orders["ord-stale-1"].completed);
        assert_eq!(
            rt.pending_exit_plans["ord-stale-1"].status,
            PendingExitPlanStatus::AwaitingEntryFill
        );
        srv.abort();
    }

    #[tokio::test]
    async fn closed_session_pushes_snapshot_and_config_heartbeat_without_empty_run_telemetry() {
        use bytes::Bytes;
        use http_body_util::Full;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use tokio::net::TcpListener;

        let api_hits: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let api_hits_srv = Arc::clone(&api_hits);
        let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let api_port = api_listener.local_addr().unwrap().port();
        let api_srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = api_listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&api_hits_srv);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let hits = Arc::clone(&hits);
                        async move {
                            let method = req.method().as_str().to_string();
                            let path = req.uri().path().to_string();
                            hits.lock().unwrap().push((method.clone(), path.clone()));
                            let (code, body) = if method == "POST"
                                && (path.ends_with("/telemetry/snapshots")
                                    || path.ends_with("/telemetry/config")
                                    || path.ends_with("/telemetry/runs"))
                            {
                                (200u16, r#"{"ok":true}"#)
                            } else if path.ends_with("/watchlist") {
                                (200u16, r#"{"symbols":["QQQ"]}"#)
                            } else {
                                (404u16, r#"{"error":"not_found"}"#)
                            };
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::from_u16(code).unwrap())
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        let gw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gw_port = gw_listener.local_addr().unwrap().port();
        let gw_srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = gw_listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(|req: Request<hyper::body::Incoming>| async move {
                        let (code, body) = match req.uri().path() {
                            "/v1/account" => (
                                200u16,
                                r#"{"plugin_id":"alpaca","environment":"paper","account_id":"acct-1","account_label":"paper","status":"ACTIVE","currency":"USD","cash":"100000","buying_power":"100000","equity":"100000","last_equity":"100000"}"#,
                            ),
                            "/v1/positions" => (200u16, r#"{"positions":[]}"#),
                            "/v1/orders" => (200u16, r#"{"orders":[]}"#),
                            "/v1/capabilities" => (200u16, r#"{"supports_oco_orders":true}"#),
                            "/v1/clock" => (
                                200u16,
                                r#"{"timestamp":"2026-12-26T20:00:00Z","is_open":false,"session_phase":"closed","next_open":"2026-12-28T14:30:00Z","next_close":"2026-12-24T18:00:00Z"}"#,
                            ),
                            "/v1/fills" => (200u16, r#"{"fills":[]}"#),
                            "/v1/wash-sales" => (200u16, r#"{"cooldowns":[]}"#),
                            _ => (200u16, "{}"),
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(code).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(body)))
                                .unwrap(),
                        )
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });

        struct CountingGuardAdapter(Arc<AtomicUsize>);
        #[async_trait::async_trait]
        impl DecisionAdapter for CountingGuardAdapter {
            async fn decide(&self, _ctx: &CycleContext) -> Result<AdapterDecision, crate::adapters::AdapterError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                unreachable!("closed session must never invoke adapter.decide");
            }
            fn name(&self) -> &'static str {
                "counting_guard"
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let api_url = format!("http://127.0.0.1:{api_port}");
        let gw_url = format!("http://127.0.0.1:{gw_port}");
        let broker = crate::broker::gateway::TradeGatewayBroker::new(
            gw_url.clone(),
            Some("gw-tok".into()),
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let client = QuantVibeClient::new_with_policy(
            api_url.clone(),
            Some("qv_test_closed_heartbeat_token".into()),
            crate::config::UploadPolicy::Allowlist,
            &[],
        )
        .unwrap()
        .with_retry_config(0, 1);

        for slug in ["system-short-term-alpha", "system-long-term-player"] {
            api_hits.lock().unwrap().clear();
            let calls = Arc::new(AtomicUsize::new(0));
            let adapter = CountingGuardAdapter(Arc::clone(&calls));
            let mut cfg = AgentConfig {
                agent_id: format!("ag-closed-{slug}"),
                template_slug: slug.to_string(),
                execution_env: ExecutionEnv::Paper,
                api_base_url: api_url.clone(),
                mcp_base_url: api_url.clone(),
                broker: Some(crate::config::BrokerKind::TradeGateway),
                trade_gateway_url: Some(gw_url.clone()),
                push_telemetry: true,
                commit_intents: false,
                approval_queue_path: Some(tmp.path().join(format!("{slug}.appr.json")).to_string_lossy().into()),
                velocity_ledger_path: Some(tmp.path().join(format!("{slug}.vel.json")).to_string_lossy().into()),
                ..AgentConfig::default()
            };
            cfg.risk_overrides.allow_off_hours_paper_orders = Some(false);

            let summary = run_once_cycle(
                &cfg,
                &client,
                &broker,
                &adapter,
                CycleOptions {
                    dry_run: false,
                    no_telemetry: false,
                    allow_live: false,
                    now_override: Some("2026-12-26T20:00:00Z".parse().unwrap()),
                },
            )
            .await
            .unwrap();

            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert!(summary.telemetry_pushed, "snapshot/config heartbeat must mark telemetry_pushed=true");
            assert!(summary.telemetry_errors.is_empty(), "{:?}", summary.telemetry_errors);
            let hits = api_hits.lock().unwrap().clone();
            assert_eq!(
                hits.iter().filter(|(m, p)| m == "POST" && p.ends_with("/telemetry/snapshots")).count(),
                1,
                "closed session must still push NAV snapshot heartbeat: {hits:?}"
            );
            assert_eq!(
                hits.iter().filter(|(m, p)| m == "POST" && p.ends_with("/telemetry/config")).count(),
                1,
                "closed session must still push config heartbeat: {hits:?}"
            );
            assert_eq!(
                hits.iter().filter(|(m, p)| m == "POST" && p.ends_with("/telemetry/runs")).count(),
                0,
                "closed session must NOT push empty-grounding telemetry/runs: {hits:?}"
            );
            assert!(
                !hits.iter().any(|(_, p)| p.contains("/ground-truth") || p.contains("/discover") || p.contains("/quotes")),
                "closed session must skip expensive platform fetches: {hits:?}"
            );
        }

        api_srv.abort();
        gw_srv.abort();
    }

    #[test]
    fn stand_pat_baseline_cited_metrics_prefers_platform_packs_and_stable_keys() {
        let exp = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        let broker_pack = GroundTruthPackProto {
            snapshot_id: "broker-quote-AA-1".to_string(),
            symbol: "AA".to_string(),
            as_of_utc: Utc::now().to_rfc3339(),
            snapshot_sha256: String::new(),
            spot_price: Some(DecimalValue::from_str_exact("38.50").unwrap()),
            numeric_ground_truth: BTreeMap::from([("spot_price".to_string(), 38.50)]),
            decision_card_json: String::new(),
            expires_at_utc: exp.clone(),
            hydrated_options: Vec::new(),
        };
        let opt_chain_pack = GroundTruthPackProto {
            snapshot_id: "opt-chain-AOPT-1".to_string(),
            symbol: "AOPT".to_string(),
            as_of_utc: Utc::now().to_rfc3339(),
            snapshot_sha256: String::new(),
            spot_price: Some(DecimalValue::from_str_exact("95.00").unwrap()),
            numeric_ground_truth: BTreeMap::from([("spot_price".to_string(), 95.0)]),
            decision_card_json: String::new(),
            expires_at_utc: exp.clone(),
            hydrated_options: Vec::new(),
        };
        let platform_pack = GroundTruthPackProto {
            snapshot_id: "gt_msft_real".to_string(),
            symbol: "MSFT".to_string(),
            as_of_utc: Utc::now().to_rfc3339(),
            snapshot_sha256: "sha".to_string(),
            spot_price: None,
            numeric_ground_truth: BTreeMap::from([
                ("ask_price".to_string(), 421.0),
                ("change_pct".to_string(), 1.25),
                ("close".to_string(), 420.0),
            ]),
            decision_card_json: String::new(),
            expires_at_utc: exp,
            hydrated_options: Vec::new(),
        };

        // Mixed packs: must exclude synthetic `broker-quote-*` & `opt-chain-*` and pick stable `close` over volatile `ask_price`.
        let mixed = build_stand_pat_baseline_cited_metrics(&[
            broker_pack.clone(),
            opt_chain_pack,
            platform_pack,
        ]);
        assert!(!mixed.keys().any(|k| k.starts_with("AA.") || k.starts_with("AOPT.")));
        assert_eq!(mixed.get("MSFT.close"), Some(&420.0));

        // Standalone broker-only fallback still works cleanly.
        let standalone = build_stand_pat_baseline_cited_metrics(&[broker_pack]);
        assert_eq!(standalone.get("spot_price"), Some(&38.50));
    }
}
