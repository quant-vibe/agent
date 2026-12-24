use crate::adapters::{
    compact_desk_cards_for_cycle,
    compact_ground_truth_for_cycle, compact_open_orders_for_prompt,
    daily_drawdown_prompt_banner, decision_output_contract_prompt,
    effective_buy_funds_prompt_banner, hydrated_options_prompt_banner,
    invested_capital_cap_prompt_banner, parse_adapter_decision_json,
    same_session_churn_cooldown_prompt_banner, sanitize_trajectory_detail, truncate_utf8_bytes,
    unprotected_holdings_prompt_banner, wash_sale_cooldown_prompt_banner,
    watched_symbols_with_strategy_pool_prompt_banner, AdapterDecision, AdapterError, CycleContext,
    DecisionAdapter, TrajectoryEvent, MAX_TRAJECTORY_EVENTS,
};
use crate::dlp::{redact_secrets, scan_text, DlpScanMode};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MAX_CODEX_STDOUT_BYTES: usize = 8 * 1024 * 1024;
const MAX_CODEX_STDERR_BYTES: usize = 256 * 1024;
use tokio::process::Command;

const DEFAULT_CODEX_TIMEOUT_SECS: u64 = 180;

/// Standard vendor-neutral opt-out environment variables enforced on child Codex CLI processes
/// so official vendor telemetry, OTLP export, and update pings stay OFF by default without
/// affecting QuantVibe's own user-initiated run/trajectory uploads (`push_run`).
pub const VENDOR_PRIVACY_OPT_OUT_ENV: &[(&str, &str)] = &[
    ("DO_NOT_TRACK", "1"),
    ("OTEL_SDK_DISABLED", "true"),
    ("OTEL_TRACES_EXPORTER", "none"),
    ("OTEL_METRICS_EXPORTER", "none"),
    ("OTEL_LOGS_EXPORTER", "none"),
    ("NO_UPDATE_NOTIFIER", "1"),
];

/// Verified `-c key=value` Codex CLI overrides disabling official vendor analytics, feedback,
/// OTLP export, startup update checks, disk history persistence, and cross-run memories.
pub const CODEX_PRIVACY_CLI_OVERRIDES: &[&str] = &[
    "check_for_update_on_startup=false",
    "analytics.enabled=false",
    "feedback.enabled=false",
    "otel.exporter=\"none\"",
    "otel.trace_exporter=\"none\"",
    "otel.metrics_exporter=\"none\"",
    "otel.log_user_prompt=false",
    "otel.log_agent_responses=false",
    "history.persistence=\"none\"",
    "memories.generate_memories=false",
    "memories.use_memories=false",
    "features.memories=false",
    "features.external_agent_memory_import=false",
];

const EPHEMERAL_CODEX_PRIVACY_CONFIG_TOML: &str = "\
check_for_update_on_startup = false\n\n\
[analytics]\n\
enabled = false\n\n\
[feedback]\n\
enabled = false\n\n\
[otel]\n\
exporter = \"none\"\n\
trace_exporter = \"none\"\n\
metrics_exporter = \"none\"\n\
log_user_prompt = false\n\
log_agent_responses = false\n\
log_sse_deltas = false\n\
log_guardian_assessments = false\n\n\
[history]\n\
persistence = \"none\"\n\
max_bytes = 0\n\n\
[memories]\n\
generate_memories = false\n\
use_memories = false\n\
dedicated_tools = false\n\
no_memories_if_mcp_or_web_search = true\n\
max_raw_memories_for_consolidation = 0\n\
max_unused_days = 0\n\
max_rollouts_per_startup = 0\n\n\
[features]\n\
memories = false\n\
external_agent_memory_import = false\n\
analytics_plan_history = false\n\
runtime_metrics = false\n\
in_app_updates = false\n\
plugin_discovery_prefetch = false\n\
plugin_sharing = false\n\
recommended_plugins = false\n\
daemon_auto_start = false\n";

/// Explicit safe environment allowlist forwarded to Codex CLI child processes.
/// Broker credentials (`ALPACA_*`, `APCA_*`, `*BROKER*`) are NEVER permitted.
pub const CHILD_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "OPENAI_MODEL",
    "QUANTVIBE_API_KEY",
    "QUANTVIBE_API_BASE_URL",
    "QUANTVIBE_MCP_BASE_URL",
];

/// Constructs a strictly sanitized environment map for child CLI processes.
/// Uses an explicit allowlist AND unconditionally strips any key containing
/// `ALPACA`, `APCA`, or `BROKER` (case-insensitive).
pub fn build_sanitized_child_env(parent_env: &[(String, String)]) -> Vec<(String, String)> {
    parent_env
        .iter()
        .filter(|(k, _)| {
            let upper = k.to_ascii_uppercase();
            if upper.contains("ALPACA")
                || upper.contains("APCA")
                || upper.contains("BROKER")
                || upper.contains("GATEWAY")
            {
                return false;
            }
            CHILD_ENV_ALLOWLIST.contains(&k.as_str())
        })
        .cloned()
        .collect()
}

/// Local Codex CLI adapter wired to `quant-agent mcp-serve` with strict broker
/// environment stripping (`Command::env_clear()` + explicit allowlist).
#[derive(Debug, Clone)]
pub struct CodexCliAdapter {
    codex_bin: String,
    explicit_bin: bool,
    model: Option<String>,
    api_base_url: Option<String>,
    mcp_base_url: Option<String>,
    openai_base_url: Option<String>,
    no_mcp: bool,
    env_overrides: Option<Vec<(String, String)>>,
    timeout: Duration,
}

impl CodexCliAdapter {
    pub fn new(codex_bin: Option<String>, model: Option<String>) -> Self {
        let explicit = codex_bin
            .as_deref()
            .map(str::trim)
            .is_some_and(|s| !s.is_empty());
        let bin = codex_bin
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                std::env::var("CODEX_BIN")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| "codex".to_string());
        let cleaned_model = model.filter(|s| !s.trim().is_empty());
        let timeout_secs = std::env::var("QUANT_AGENT_CODEX_TIMEOUT_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_CODEX_TIMEOUT_SECS);
        Self {
            codex_bin: bin,
            explicit_bin: explicit,
            model: cleaned_model,
            api_base_url: None,
            mcp_base_url: None,
            openai_base_url: None,
            no_mcp: false,
            env_overrides: None,
            timeout: Duration::from_secs(timeout_secs),
        }
    }

    pub fn without_mcp(mut self) -> Self {
        self.no_mcp = true;
        self.api_base_url = None;
        self.mcp_base_url = None;
        self
    }

    pub fn with_env_overrides(mut self, env: Vec<(String, String)>) -> Self {
        if !self.explicit_bin {
            if let Some(bin) = env
                .iter()
                .find(|(k, _)| k == "CODEX_BIN")
                .map(|(_, v)| v.trim())
                .filter(|s| !s.is_empty())
            {
                self.codex_bin = bin.to_string();
            }
        }
        self.env_overrides = Some(env);
        self
    }

    pub fn with_openai_base_url(mut self, base_url: impl Into<String>) -> Self {
        let cleaned = base_url.into().trim().to_string();
        if !cleaned.is_empty() {
            self.openai_base_url = Some(cleaned);
        }
        self
    }

    pub fn with_quantvibe_endpoints(
        mut self,
        api_base_url: impl Into<String>,
        mcp_base_url: impl Into<String>,
    ) -> Self {
        let api = api_base_url.into().trim().to_string();
        let mcp = mcp_base_url.into().trim().to_string();
        if !api.is_empty() {
            self.api_base_url = Some(api);
        }
        if !mcp.is_empty() {
            self.mcp_base_url = Some(mcp);
        }
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn codex_bin(&self) -> &str {
        &self.codex_bin
    }
}

pub fn build_codex_prompt(ctx: &CycleContext) -> Result<String, AdapterError> {
    build_codex_prompt_with_tools(ctx, false)
}

pub(crate) fn build_codex_prompt_with_tools(
    ctx: &CycleContext,
    allow_tools: bool,
) -> Result<String, AdapterError> {
    let compact_cards = compact_desk_cards_for_cycle(ctx);
    let compact_ground_truth = compact_ground_truth_for_cycle(&ctx.ground_truth, &ctx.desk_cards);
    let compact_open_orders = compact_open_orders_for_prompt(&ctx.open_orders);
    let effective_buy_funds = ctx.effective_buy_funds_summary();
    let invested_cap = ctx.invested_cap_state();
    let invested_cap_json = invested_cap.as_ref().and_then(|r| r.as_ref().ok());
    let context_json = serde_json::to_string(&json!({
        "run_id": ctx.run_id,
        "agent_id": ctx.agent_id,
        "symbols": ctx.symbols,
        "account": ctx.account,
        "effective_available_buy_funds": effective_buy_funds,
        "invested_capital_cap": invested_cap_json,
        "open_orders": compact_open_orders,
        "unprotected_holdings": ctx.unprotected_holdings,
        "wash_sale_cooldowns": crate::adapters::visible_wash_sale_cooldowns(
            ctx.risk_policy.wash_sale_policy,
            &ctx.wash_sale_cooldowns,
        ),
        "market_session": ctx.market_session,
        "risk_policy": ctx.risk_policy,
        "regime_policy": ctx.risk_policy.regime_policy,
        "news_review": ctx.news_review,
        "price_review": ctx.price_review,
        "market_cycle": ctx.market_cycle,
        "effective_regime_guidance": ctx.effective_regime_guidance,
        "permission_summary": ctx.permission_summary,
        "permission_feedback": ctx.permission_feedback,
        "quotes": ctx.quotes,
        "ground_truth": compact_ground_truth,
        "option_chains": ctx.option_chains,
        "desk_cards": compact_cards,
    }))
    .map_err(|e| AdapterError::Parse(e.to_string()))?;

    let session_block = ctx
        .market_session
        .as_ref()
        .map(|ms| {
            format!(
                "{}\n\n",
                ms.prompt_guidance_with_bracket(
                    ctx.risk_policy.allow_extended_hours,
                    ctx.risk_policy.require_bracket_on_entry,
                )
            )
        })
        .unwrap_or_default();

    let drawdown_block = daily_drawdown_prompt_banner(&ctx.account, &ctx.risk_policy)
        .map(|b| format!("{b}\n\n"))
        .unwrap_or_default();
    let invested_cap_block = invested_capital_cap_prompt_banner(invested_cap.as_ref())
        .map(|b| format!("{b}\n\n"))
        .unwrap_or_default();
    let profit_mandate_block = format!(
        "{}\n\n",
        crate::mandate::productivity(ctx, invested_cap.as_ref(), &effective_buy_funds)
    );
    let buy_funds_block = format!(
        "{}\n\n",
        effective_buy_funds_prompt_banner(&effective_buy_funds)
    );
    let unprotected_block =
        unprotected_holdings_prompt_banner(&ctx.unprotected_holdings, ctx.market_session.as_ref())
            .map(|b| format!("{b}\n\n"))
            .unwrap_or_default();
    let wash_sale_block = wash_sale_cooldown_prompt_banner(
        ctx.risk_policy.wash_sale_policy,
        &ctx.wash_sale_cooldowns,
    )
    .map(|b| format!("{b}\n\n"))
    .unwrap_or_default();
    let churn_block = same_session_churn_cooldown_prompt_banner(
        &ctx.same_session_closed,
        ctx.risk_policy.same_session_reentry_cooldown_mins,
    )
    .map(|b| format!("{b}\n\n"))
    .unwrap_or_default();
    let watchlist_block = watched_symbols_with_strategy_pool_prompt_banner(
        &ctx.watched_symbols,
        &ctx.strategy_pool_items,
    )
    .map(|b| format!("{b}\n\n"))
    .unwrap_or_default();
    let options_block =
        hydrated_options_prompt_banner(&ctx.option_chains, ctx.risk_policy.allow_options)
            .map(|b| format!("{b}\n\n"))
            .unwrap_or_default();
    let regime_block = crate::adapters::regime_policy_prompt_banner(
        &ctx.risk_policy.regime_policy,
        ctx.effective_regime_guidance.as_ref(),
    )
    .map(|b| format!("{b}\n\n"))
    .unwrap_or_default();
    let tool_appendix = if allow_tools {
        crate::adapters::allow_tools_prompt_appendix_for_codex(ctx)
    } else {
        String::new()
    };
    let prompt = format!(
        "You are running inside the local `quant-agent` zero-custody runtime.\n\
         Read-only research tools: `quant-agent mcp-serve` (MCP server `quantvibe`), remote `quantvibe_platform` MCP (when configured), installed read-only agent skills, and web search for independent verification.{tool_appendix}\n\
         Validate every cited metric within 1.0% of GroundTruthPacks for Dexter grounding and reply with ONLY the single strict JSON decision object.\n\
         Strategy template (`{}`):\n{}\n\n\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\
         {}\n\n\
         Read-only cycle context JSON:\n{}",
        ctx.template.slug,
        ctx.template.body_markdown,
        crate::price_review::guidance(ctx),
        crate::news_review::guidance(&ctx.news_review),
        session_block,
        drawdown_block,
        invested_cap_block,
        profit_mandate_block,
        buy_funds_block,
        unprotected_block,
        wash_sale_block,
        churn_block,
        watchlist_block,
        options_block,
        regime_block,
        decision_output_contract_prompt("codex_cli"),
        context_json
    );
    let report = scan_text(&prompt, DlpScanMode::ConfigFile);
    if !report.passed {
        return Err(AdapterError::Configuration(format!(
            "pre-flight DLP scan blocked Codex CLI prompt ({} secret violation(s))",
            report.violations.len()
        )));
    }
    Ok(prompt)
}

/// Build the canonical `codex exec` argv for `CodexCliAdapter` with `--ephemeral` and all
/// verified telemetry/analytics/feedback/OTLP/history/memories-off overrides enabled by default.
pub fn build_codex_exec_args(mcp_cmd_cfg: &str, model: Option<&str>) -> Vec<String> {
    build_codex_exec_args_with_mcp(mcp_cmd_cfg, model, true)
}

/// Build `codex exec` argv, optionally omitting the QuantVibe MCP server overrides
/// (e.g. during isolated causal historical replay where live MCP reads must be blocked).
pub fn build_codex_exec_args_with_mcp(
    mcp_cmd_cfg: &str,
    model: Option<&str>,
    include_mcp: bool,
) -> Vec<String> {
    build_codex_exec_args_with_mcp_and_search(mcp_cmd_cfg, model, include_mcp, include_mcp)
}

/// Build `codex exec` argv with explicit toggles for QuantVibe MCP overrides and live web search.
pub fn build_codex_exec_args_with_mcp_and_search(
    mcp_cmd_cfg: &str,
    model: Option<&str>,
    include_mcp: bool,
    enable_web_search: bool,
) -> Vec<String> {
    let mut args = vec![
        "exec".to_string(),
        "--sandbox".to_string(),
        "read-only".to_string(),
        "--skip-git-repo-check".to_string(),
        "--ephemeral".to_string(),
        "--json".to_string(),
    ];
    for &override_kv in CODEX_PRIVACY_CLI_OVERRIDES {
        args.push("-c".to_string());
        args.push(override_kv.to_string());
    }
    if include_mcp {
        args.push("-c".to_string());
        args.push(mcp_cmd_cfg.to_string());
        args.push("-c".to_string());
        args.push(r#"mcp_servers.quantvibe.args=["mcp-serve"]"#.to_string());
    }
    args.push("-c".to_string());
    if enable_web_search {
        args.push(r#"web_search="live""#.to_string());
    } else {
        args.push(r#"web_search="disabled""#.to_string());
    }
    if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--model".to_string());
        args.push(m.to_string());
    }
    args.push("-".to_string());
    args
}

fn is_web_search_disabled_value(raw: &str) -> bool {
    let t = raw.trim();
    t == "0"
        || t.eq_ignore_ascii_case("false")
        || t.eq_ignore_ascii_case("no")
        || t.eq_ignore_ascii_case("off")
}

#[cfg(unix)]
fn set_mode_best_effort(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    if let Err(err) = fs::set_permissions(path, fs::Permissions::from_mode(mode)) {
        tracing::warn!(
            path = %path.display(),
            mode = format_args!("{mode:#o}"),
            error = %err,
            "failed to set permissions on ephemeral Codex CLI path"
        );
    }
}

#[cfg(not(unix))]
fn set_mode_best_effort(_path: &Path, _mode: u32) {}

fn upsert_env(env: &mut Vec<(String, String)>, key: &str, val: impl Into<String>) {
    let v = val.into();
    if let Some((_, existing)) = env.iter_mut().find(|(k, _)| k == key) {
        *existing = v;
    } else {
        env.push((key.to_string(), v));
    }
}

/// Locate host `~/.codex/auth.json` when it is a regular non-symlink non-empty file.
pub fn find_host_codex_auth_json(host_home: Option<&str>) -> Option<PathBuf> {
    let hh = host_home.map(str::trim).filter(|s| !s.is_empty())?;
    let codex_dir = Path::new(hh).join(".codex");
    let dir_meta = fs::symlink_metadata(&codex_dir).ok()?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return None;
    }
    let src_auth = codex_dir.join("auth.json");
    let meta = fs::symlink_metadata(&src_auth).ok()?;
    (!meta.file_type().is_symlink() && meta.is_file() && meta.len() > 0).then_some(src_auth)
}

/// Returns `true` when Codex CLI has either `OPENAI_API_KEY` or a valid host `~/.codex/auth.json`.
pub fn has_codex_credentials_from_env(parent_env: &[(String, String)]) -> bool {
    let has_api_key = parent_env
        .iter()
        .any(|(k, v)| k == "OPENAI_API_KEY" && !v.trim().is_empty());
    if has_api_key {
        return true;
    }
    let host_home = parent_env
        .iter()
        .find(|(k, _)| k == "HOME")
        .map(|(_, v)| v.as_str());
    find_host_codex_auth_json(host_home).is_some()
}

/// Stage an isolated ephemeral `codex_home/`, `home/`, and `tmp/` inside `isolated_root`
/// with a hardened `config.toml` (telemetry/OTLP/history/memories OFF) and enforce
/// vendor-neutral opt-out env vars on `sanitized`. Never copies prior history, sessions,
/// or memory files from host `~/.codex`.
#[cfg(test)]
fn render_ephemeral_codex_config(
    openai_base_url: Option<&str>,
    has_api_key: bool,
) -> std::io::Result<String> {
    render_ephemeral_codex_config_with_mcp(openai_base_url, has_api_key, None, false)
}

fn render_ephemeral_codex_config_with_mcp(
    openai_base_url: Option<&str>,
    has_api_key: bool,
    mcp_base_url: Option<&str>,
    has_quantvibe_api_key: bool,
) -> std::io::Result<String> {
    let mut out = if let Some(trimmed) = openai_base_url.map(str::trim).filter(|s| !s.is_empty()) {
        if trimmed.bytes().any(|b| b.is_ascii_control()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "OPENAI_BASE_URL must not contain control characters",
            ));
        }
        crate::adapters::openai::validate_openai_base_url(trimmed)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("{e}")))?;
        let escaped = serde_json::to_string(trimmed).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid OPENAI_BASE_URL: {e}"),
            )
        })?;
        let env_key_line = if has_api_key {
            "env_key = \"OPENAI_API_KEY\"\n"
        } else {
            "requires_openai_auth = true\n"
        };
        format!(
            "model_provider = \"custom_openai\"\n{EPHEMERAL_CODEX_PRIVACY_CONFIG_TOML}\n\
             [model_providers.custom_openai]\n\
             name = \"OpenAI\"\n\
             base_url = {escaped}\n\
             wire_api = \"responses\"\n\
             supports_websockets = false\n\
             {env_key_line}"
        )
    } else {
        EPHEMERAL_CODEX_PRIVACY_CONFIG_TOML.to_string()
    };

    if let Some(raw_mcp) = mcp_base_url.map(str::trim).filter(|s| !s.is_empty()) {
        if raw_mcp.bytes().any(|b| b.is_ascii_control()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "QUANTVIBE_MCP_BASE_URL must not contain control characters",
            ));
        }
        agent_swarm_core::validate_mcp_url(raw_mcp).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid QUANTVIBE_MCP_BASE_URL: {e}"),
            )
        })?;
        let normalized = crate::adapters::mcp_config::normalize_platform_mcp_url(raw_mcp);
        agent_swarm_core::validate_mcp_url(&normalized).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid QUANTVIBE_MCP_BASE_URL: {e}"),
            )
        })?;
        let escaped_url = serde_json::to_string(&normalized).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("invalid QUANTVIBE_MCP_BASE_URL: {e}"),
            )
        })?;
        out.push_str(&format!(
            "\n[mcp_servers.quantvibe_platform]\nurl = {escaped_url}\n"
        ));
        if has_quantvibe_api_key {
            out.push_str("bearer_token_env_var = \"QUANTVIBE_API_KEY\"\n");
        }
    }

    Ok(out)
}

#[cfg(test)]
fn stage_ephemeral_codex_env(
    isolated_root: &Path,
    sanitized: &mut Vec<(String, String)>,
    host_home: Option<&str>,
) -> std::io::Result<PathBuf> {
    stage_ephemeral_codex_env_with_skills(isolated_root, sanitized, host_home, None)
}

fn stage_ephemeral_codex_env_with_skills(
    isolated_root: &Path,
    sanitized: &mut Vec<(String, String)>,
    host_home: Option<&str>,
    skills_dirs: Option<&str>,
) -> std::io::Result<PathBuf> {
    let codex_home = isolated_root.join("codex_home");
    let home_dir = isolated_root.join("home");
    let tmp_dir = isolated_root.join("tmp");
    for d in [&codex_home, &home_dir, &tmp_dir] {
        fs::create_dir_all(d)?;
        set_mode_best_effort(d, 0o700);
    }

    let has_api_key = sanitized
        .iter()
        .any(|(k, v)| k == "OPENAI_API_KEY" && !v.trim().is_empty());
    let openai_base_url = sanitized
        .iter()
        .find(|(k, _)| k == "OPENAI_BASE_URL")
        .map(|(_, v)| v.clone());
    let mcp_base_url = sanitized
        .iter()
        .find(|(k, _)| k == "QUANTVIBE_MCP_BASE_URL")
        .map(|(_, v)| v.clone());
    let has_quantvibe_api_key = sanitized
        .iter()
        .any(|(k, v)| k == "QUANTVIBE_API_KEY" && !v.trim().is_empty());
    let cfg_contents = render_ephemeral_codex_config_with_mcp(
        openai_base_url.as_deref(),
        has_api_key,
        mcp_base_url.as_deref(),
        has_quantvibe_api_key,
    )?;
    let cfg_path = codex_home.join("config.toml");
    fs::write(&cfg_path, cfg_contents)?;
    set_mode_best_effort(&cfg_path, 0o600);

    if let Some(raw_skills) = skills_dirs.map(str::trim).filter(|s| !s.is_empty()) {
        crate::adapters::mcp_config::stage_skills_from_dirs(
            raw_skills,
            &codex_home.join("skills"),
        )?;
    }

    // If authenticating via host Codex OAuth/auth.json instead of OPENAI_API_KEY, copy ONLY
    // the regular non-symlink auth.json (never history.jsonl, sessions/, memories/, or config.toml).
    if !has_api_key {
        if let Some(src_auth) = find_host_codex_auth_json(host_home) {
            let dst_auth = codex_home.join("auth.json");
            if fs::copy(&src_auth, &dst_auth).is_ok() {
                set_mode_best_effort(&dst_auth, 0o600);
            }
        }
    }

    sanitized.retain(|(k, _)| !k.starts_with("OTEL_EXPORTER_OTLP_"));
    upsert_env(
        sanitized,
        "CODEX_HOME",
        codex_home.to_string_lossy().into_owned(),
    );
    upsert_env(sanitized, "HOME", home_dir.to_string_lossy().into_owned());
    upsert_env(
        sanitized,
        "XDG_CONFIG_HOME",
        home_dir.join(".config").to_string_lossy().into_owned(),
    );
    upsert_env(
        sanitized,
        "XDG_DATA_HOME",
        home_dir
            .join(".local")
            .join("share")
            .to_string_lossy()
            .into_owned(),
    );
    upsert_env(
        sanitized,
        "XDG_CACHE_HOME",
        home_dir.join(".cache").to_string_lossy().into_owned(),
    );
    let tmp_str = tmp_dir.to_string_lossy().into_owned();
    upsert_env(sanitized, "TMPDIR", tmp_str.clone());
    upsert_env(sanitized, "TEMP", tmp_str.clone());
    upsert_env(sanitized, "TMP", tmp_str);
    for &(k, v) in VENDOR_PRIVACY_OPT_OUT_ENV {
        upsert_env(sanitized, k, v);
    }

    Ok(codex_home)
}

#[async_trait]
impl DecisionAdapter for CodexCliAdapter {
    async fn decide(&self, ctx: &CycleContext) -> Result<AdapterDecision, AdapterError> {
        let parent_env: Vec<(String, String)> = self
            .env_overrides
            .clone()
            .unwrap_or_else(|| std::env::vars().collect());
        let host_home = parent_env
            .iter()
            .find(|(k, _)| k == "HOME")
            .map(|(_, v)| v.clone());
        let mut sanitized = build_sanitized_child_env(&parent_env);
        if self.no_mcp {
            sanitized.retain(|(k, _)| {
                k != "QUANTVIBE_API_BASE_URL"
                    && k != "QUANTVIBE_MCP_BASE_URL"
                    && k != "QUANTVIBE_API_KEY"
            });
        } else {
            if let Some(ref api_url) = self.api_base_url {
                if !sanitized.iter().any(|(k, _)| k == "QUANTVIBE_API_BASE_URL") {
                    sanitized.push(("QUANTVIBE_API_BASE_URL".to_string(), api_url.clone()));
                }
            }
            if let Some(ref mcp_url) = self.mcp_base_url {
                if !sanitized.iter().any(|(k, _)| k == "QUANTVIBE_MCP_BASE_URL") {
                    sanitized.push(("QUANTVIBE_MCP_BASE_URL".to_string(), mcp_url.clone()));
                }
            }
        }
        if let Some(ref base_url) = self.openai_base_url {
            upsert_env(&mut sanitized, "OPENAI_BASE_URL", base_url.clone());
        }

        let prompt = build_codex_prompt_with_tools(ctx, !self.no_mcp)?;

        let quant_agent_cmd = resolve_quant_agent_bin();
        let mcp_cmd_cfg = format!(
            "mcp_servers.quantvibe.command={}",
            serde_json::to_string(&quant_agent_cmd).unwrap_or_else(|_| "\"quant-agent\"".into())
        );

        // P1-3 + privacy isolation: Spawn Codex CLI in an isolated empty temp dir with
        // `--sandbox read-only`, `--ephemeral`, hardened ephemeral `CODEX_HOME`, and official
        // telemetry/memory/history OFF by default so it can NEVER read `./.env` or build
        // persistent cross-run memory/history on disk.
        let skills_dirs = if self.no_mcp {
            None
        } else {
            parent_env
                .iter()
                .find(|(k, _)| k == "QUANT_SKILLS_DIRS")
                .map(|(_, v)| v.clone())
        };
        let enable_web_search = !self.no_mcp
            && !parent_env.iter().any(|(k, v)| {
                k == "QUANT_CODEX_ENABLE_WEB_SEARCH" && is_web_search_disabled_value(v)
            });
        let isolated_dir = tempfile::Builder::new()
            .prefix("quant-agent-codex-")
            .tempdir()?;
        stage_ephemeral_codex_env_with_skills(
            isolated_dir.path(),
            &mut sanitized,
            host_home.as_deref(),
            skills_dirs.as_deref(),
        )?;
        let mut args = build_codex_exec_args_with_mcp_and_search(
            &mcp_cmd_cfg,
            self.model.as_deref(),
            !self.no_mcp,
            enable_web_search,
        );

        if !self.no_mcp {
            if let Some(desk) = crate::mandate::Mandate::from_slug(&ctx.template.slug) {
                let setting = format!(
                    "mcp_servers.quantvibe.env.QUANTVIBE_TEMPLATE_SLUG=\"{}\"",
                    desk.canonical_slug()
                );
                args.splice(1..1, ["-c".to_string(), setting]);
            }
            if !ctx.agent_id.trim().is_empty() {
                if let Ok(encoded) = serde_json::to_string(ctx.agent_id.trim()) {
                    let setting = format!("mcp_servers.quantvibe.env.QUANTVIBE_AGENT_ID={encoded}");
                    args.splice(1..1, ["-c".to_string(), setting]);
                }
            }
        }
        let extra_owned: Vec<String> = sanitized
            .iter()
            .filter(|(k, _)| k == "OPENAI_API_KEY" || k == "QUANTVIBE_API_KEY")
            .map(|(_, v)| v.clone())
            .filter(|v| !v.trim().is_empty())
            .collect();

        let mut cmd = Command::new(&self.codex_bin);
        cmd.env_clear()
            .envs(sanitized)
            .current_dir(isolated_dir.path())
            .kill_on_drop(true);
        cmd.args(&args);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn().map_err(|e| {
            AdapterError::Process(format!(
                "failed to spawn Codex CLI `{}`: {e}",
                self.codex_bin
            ))
        })?;

        let stdin_pipe = child.stdin.take();
        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();
        let prompt_bytes = prompt.into_bytes();

        let stdin_handle = tokio::spawn(async move {
            if let Some(mut stdin) = stdin_pipe {
                if let Err(err) = stdin.write_all(&prompt_bytes).await {
                    if err.kind() != std::io::ErrorKind::BrokenPipe {
                        return Err(err);
                    }
                }
                if let Err(err) = stdin.shutdown().await {
                    if err.kind() != std::io::ErrorKind::BrokenPipe {
                        return Err(err);
                    }
                }
            }
            Ok::<(), std::io::Error>(())
        });
        let stderr_handle = tokio::spawn(async move {
            match stderr_pipe {
                Some(p) => read_stream_bounded(p, MAX_CODEX_STDERR_BYTES, true).await,
                None => Ok((Vec::new(), false)),
            }
        });
        let stdin_abort = stdin_handle.abort_handle();
        let stderr_abort = stderr_handle.abort_handle();

        let wait_fut = async {
            let (stdout_bytes, stdout_truncated) = match stdout_pipe {
                Some(p) => read_stream_bounded(p, MAX_CODEX_STDOUT_BYTES, false).await?,
                None => (Vec::new(), false),
            };
            if stdout_truncated {
                stdin_abort.abort();
                stderr_abort.abort();
                return Ok::<_, std::io::Error>((stdout_bytes, Vec::new(), true));
            }
            match stdin_handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(err),
                Err(err) if !err.is_cancelled() => {
                    return Err(std::io::Error::other(format!(
                        "codex stdin task panicked: {err}"
                    )));
                }
                Err(_) => {}
            }
            let (stderr_bytes, _) = match stderr_handle.await {
                Ok(res) => res?,
                Err(err) if !err.is_cancelled() => {
                    return Err(std::io::Error::other(format!(
                        "codex stderr task panicked: {err}"
                    )));
                }
                Err(_) => (Vec::new(), false),
            };
            Ok((stdout_bytes, stderr_bytes, false))
        };

        let deadline = tokio::time::Instant::now() + self.timeout;
        let io_outcome = tokio::time::timeout_at(deadline, wait_fut).await;
        let (status_opt, stdout_bytes, stderr_bytes, stdout_truncated) = match io_outcome {
            Ok(Ok((stdout_bytes, stderr_bytes, true))) => {
                stdin_abort.abort();
                stderr_abort.abort();
                let _ = child.kill().await;
                let _ = child.wait().await;
                (None, stdout_bytes, stderr_bytes, true)
            }
            Ok(Ok((stdout_bytes, stderr_bytes, false))) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(remaining, child.wait()).await {
                    Ok(status_res) => (Some(status_res?), stdout_bytes, stderr_bytes, false),
                    Err(_) => {
                        stdin_abort.abort();
                        stderr_abort.abort();
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                        return Err(AdapterError::Timeout(format!(
                            "codex CLI `{}` exceeded {}s timeout",
                            self.codex_bin,
                            self.timeout.as_secs()
                        )));
                    }
                }
            }
            Ok(Err(err)) => {
                stdin_abort.abort();
                stderr_abort.abort();
                let _ = child.kill().await;
                let _ = child.wait().await;
                return Err(err.into());
            }
            Err(_) => {
                stdin_abort.abort();
                stderr_abort.abort();
                let _ = child.kill().await;
                let _ = child.wait().await;
                return Err(AdapterError::Timeout(format!(
                    "codex CLI `{}` exceeded {}s timeout",
                    self.codex_bin,
                    self.timeout.as_secs()
                )));
            }
        };
        drop(isolated_dir);
        if stdout_truncated {
            return Err(AdapterError::Parse(
                "codex CLI stdout exceeded 8 MiB limit".into(),
            ));
        }
        let extra_refs: Vec<&str> = extra_owned.iter().map(String::as_str).collect();
        let status = status_opt.expect("exit status present when stdout not truncated");
        if !status.success() {
            let stderr = String::from_utf8_lossy(&stderr_bytes);
            return Err(AdapterError::Process(format!(
                "codex CLI exited with status {}: {}",
                status,
                redact_secrets(stderr.trim(), &extra_refs)
            )));
        }

        let stdout = String::from_utf8_lossy(&stdout_bytes);
        let parsed = parse_codex_exec_ndjson(&stdout, &extra_refs)?;
        let mut decision = parse_adapter_decision_json(&parsed.agent_message, ctx, "codex_cli")?;
        decision.tool_calls_count = parsed.tool_calls_count;
        decision.tool_names = parsed.tool_names;
        decision.web_searches_count = parsed.web_searches_count;
        decision.trajectory = parsed.trajectory;
        Ok(decision)
    }

    fn name(&self) -> &'static str {
        "codex_cli"
    }
}

#[derive(Debug)]
struct ParsedCodexNdjson {
    agent_message: String,
    tool_calls_count: u32,
    tool_names: Vec<String>,
    web_searches_count: u32,
    trajectory: Vec<TrajectoryEvent>,
}

fn push_unique_tool_name(names: &mut Vec<String>, seen: &mut HashSet<String>, name: &str) {
    if seen.insert(name.to_string()) {
        names.push(name.to_string());
    }
}

fn extract_codex_agent_message_text(item: &Value) -> Option<String> {
    if let Some(s) = item.get("text").and_then(Value::as_str) {
        if !s.trim().is_empty() {
            return Some(s.to_string());
        }
        return None;
    }
    if let Some(arr) = item.get("content").and_then(Value::as_array) {
        let joined: String = arr
            .iter()
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        if !joined.trim().is_empty() {
            return Some(joined);
        }
    }
    None
}

fn push_trajectory_event(
    trajectory: &mut Vec<TrajectoryEvent>,
    next_seq: &mut u64,
    kind: &str,
    name: String,
    status: String,
    detail: Option<String>,
) {
    if trajectory.len() < MAX_TRAJECTORY_EVENTS {
        *next_seq = next_seq.saturating_add(1);
        trajectory.push(TrajectoryEvent {
            seq: *next_seq,
            kind: kind.to_string(),
            name,
            status,
            detail,
        });
    }
}

fn parse_codex_exec_ndjson(
    stdout: &str,
    extra_secrets: &[&str],
) -> Result<ParsedCodexNdjson, AdapterError> {
    const MAX_NDJSON_ERR_BYTES: usize = 512;
    let mut agent_message: Option<String> = None;
    let mut last_error_msg: Option<String> = None;
    let mut tool_calls_count: u32 = 0;
    let mut web_searches_count: u32 = 0;
    let mut tool_names: Vec<String> = Vec::new();
    let mut seen_tool_names: HashSet<String> = HashSet::new();
    let mut seen_item_ids: HashSet<String> = HashSet::new();
    let mut seen_item_statuses: HashSet<(String, String)> = HashSet::new();
    let mut trajectory: Vec<TrajectoryEvent> = Vec::new();
    let mut next_seq: u64 = 0;

    let clean = |raw: &str| -> String {
        sanitize_trajectory_detail(raw, extra_secrets).unwrap_or_else(|| "unknown".to_string())
    };

    for (line_idx, line) in stdout.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let ev_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        match ev_type {
            "error" => {
                let msg = val
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or(trimmed);
                let safe_msg =
                    truncate_utf8_bytes(&redact_secrets(msg, extra_secrets), MAX_NDJSON_ERR_BYTES);
                push_trajectory_event(
                    &mut trajectory,
                    &mut next_seq,
                    "error",
                    "codex".to_string(),
                    "warn".to_string(),
                    sanitize_trajectory_detail(&safe_msg, extra_secrets),
                );
                last_error_msg = Some(safe_msg);
            }
            "turn.failed" => {
                let msg = val
                    .get("error")
                    .and_then(|e| {
                        e.get("message")
                            .and_then(Value::as_str)
                            .or_else(|| e.as_str())
                    })
                    .unwrap_or(trimmed);
                let safe_msg =
                    truncate_utf8_bytes(&redact_secrets(msg, extra_secrets), MAX_NDJSON_ERR_BYTES);
                return Err(AdapterError::Process(format!(
                    "codex turn failed: {safe_msg}"
                )));
            }
            "turn.completed" => {
                push_trajectory_event(
                    &mut trajectory,
                    &mut next_seq,
                    "finished",
                    "turn".to_string(),
                    "completed".to_string(),
                    None,
                );
            }
            "item.completed" => {
                let Some(item) = val.get("item") else {
                    continue;
                };
                let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                let item_id = item.get("id").and_then(Value::as_str).unwrap_or("");
                let has_error = item.get("error").is_some_and(|e| !e.is_null());
                let raw_status = item.get("status").and_then(Value::as_str);

                match item_type {
                    "agent_message" => {
                        if let Some(txt) = extract_codex_agent_message_text(item) {
                            agent_message = Some(txt);
                        }
                    }
                    "mcp_tool_call" => {
                        let status = if has_error {
                            "failed"
                        } else {
                            raw_status.unwrap_or("completed")
                        };
                        let tool = item
                            .get("tool")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .or_else(|| {
                                item.get("server")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                            })
                            .unwrap_or("mcp_tool_call");
                        let clean_tool = clean(tool);
                        let clean_status = clean(status);
                        let dedup = if item_id.is_empty() {
                            format!("mcp:{line_idx}:{clean_tool}")
                        } else {
                            item_id.to_string()
                        };
                        if seen_item_ids.insert(dedup.clone()) {
                            tool_calls_count = tool_calls_count.saturating_add(1);
                            push_unique_tool_name(
                                &mut tool_names,
                                &mut seen_tool_names,
                                &clean_tool,
                            );
                        }
                        if seen_item_statuses.insert((dedup, clean_status.clone())) {
                            push_trajectory_event(
                                &mut trajectory,
                                &mut next_seq,
                                "tool_call",
                                clean_tool,
                                clean_status,
                                Some("mcp_tool_call".to_string()),
                            );
                        }
                    }
                    "web_search" => {
                        let status = if has_error {
                            "failed"
                        } else {
                            raw_status.unwrap_or("completed")
                        };
                        let clean_status = clean(status);
                        let query = item.get("query").and_then(Value::as_str).unwrap_or("");
                        let dedup = if item_id.is_empty() {
                            format!("ws:{line_idx}")
                        } else {
                            item_id.to_string()
                        };
                        if seen_item_ids.insert(dedup.clone()) {
                            tool_calls_count = tool_calls_count.saturating_add(1);
                            web_searches_count = web_searches_count.saturating_add(1);
                            push_unique_tool_name(
                                &mut tool_names,
                                &mut seen_tool_names,
                                "web_search",
                            );
                        }
                        let detail = if query.trim().is_empty() {
                            Some("web_search".to_string())
                        } else {
                            sanitize_trajectory_detail(
                                &format!("web_search: {query}"),
                                extra_secrets,
                            )
                        };
                        if seen_item_statuses.insert((dedup, clean_status.clone())) {
                            push_trajectory_event(
                                &mut trajectory,
                                &mut next_seq,
                                "tool_call",
                                "web_search".to_string(),
                                clean_status,
                                detail,
                            );
                        }
                    }
                    "command_execution" => {
                        let exit_nonzero = item
                            .get("exit_code")
                            .and_then(Value::as_i64)
                            .is_some_and(|c| c != 0);
                        let status = if has_error || exit_nonzero {
                            "failed"
                        } else {
                            raw_status.unwrap_or("completed")
                        };
                        let clean_status = clean(status);
                        let cmd = item
                            .get("command")
                            .and_then(Value::as_str)
                            .unwrap_or("command_execution");
                        let dedup = if item_id.is_empty() {
                            format!("cmd:{line_idx}")
                        } else {
                            item_id.to_string()
                        };
                        if seen_item_ids.insert(dedup.clone()) {
                            tool_calls_count = tool_calls_count.saturating_add(1);
                            push_unique_tool_name(
                                &mut tool_names,
                                &mut seen_tool_names,
                                "command_execution",
                            );
                        }
                        if seen_item_statuses.insert((dedup, clean_status.clone())) {
                            push_trajectory_event(
                                &mut trajectory,
                                &mut next_seq,
                                "tool_call",
                                clean(cmd),
                                clean_status,
                                Some("command_execution".to_string()),
                            );
                        }
                    }
                    "file_change" => {
                        let status = if has_error {
                            "failed"
                        } else {
                            raw_status.unwrap_or("completed")
                        };
                        let clean_status = clean(status);
                        let dedup = if item_id.is_empty() {
                            format!("fc:{line_idx}")
                        } else {
                            item_id.to_string()
                        };
                        if seen_item_ids.insert(dedup.clone()) {
                            tool_calls_count = tool_calls_count.saturating_add(1);
                            push_unique_tool_name(
                                &mut tool_names,
                                &mut seen_tool_names,
                                "file_change",
                            );
                        }
                        if seen_item_statuses.insert((dedup, clean_status.clone())) {
                            push_trajectory_event(
                                &mut trajectory,
                                &mut next_seq,
                                "tool_call",
                                "file_change".to_string(),
                                clean_status,
                                Some("file_change".to_string()),
                            );
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    let msg = match agent_message {
        Some(m) => m,
        None => {
            if let Some(err_msg) = last_error_msg {
                return Err(AdapterError::Process(format!(
                    "codex exec error: {err_msg}"
                )));
            }
            return Err(AdapterError::Parse(
                "codex exec --json output did not emit a completed agent_message".into(),
            ));
        }
    };
    Ok(ParsedCodexNdjson {
        agent_message: msg,
        tool_calls_count,
        tool_names,
        web_searches_count,
        trajectory,
    })
}

async fn read_stream_bounded<R: AsyncReadExt + Unpin>(
    mut reader: R,
    max_bytes: usize,
    drain_excess: bool,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut out = Vec::new();
    let mut truncated = false;
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let rem = max_bytes.saturating_sub(out.len());
        if n <= rem {
            out.extend_from_slice(&chunk[..n]);
        } else {
            out.extend_from_slice(&chunk[..rem]);
            truncated = true;
            if !drain_excess {
                break;
            }
        }
    }
    Ok((out, truncated))
}

fn resolve_quant_agent_bin() -> String {
    if let Ok(exe) = std::env::current_exe() {
        if exe
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|n| n == "quant-agent")
        {
            return exe.to_string_lossy().to_string();
        }
    }
    "quant-agent".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitized_child_env_strips_all_broker_vars_and_preserves_safe_allowlist() {
        let parent = vec![
            ("PATH".into(), "/usr/bin".into()),
            ("HOME".into(), "/home/trader".into()),
            ("OPENAI_API_KEY".into(), "sk-test-allowed".into()),
            ("QUANTVIBE_API_KEY".into(), "qv_test_allowed".into()),
            ("ALPACA_API_KEY".into(), "PK1234567890SECRET".into()),
            ("ALPACA_SECRET_KEY".into(), "super-secret-alpaca".into()),
            ("APCA_API_KEY_ID".into(), "PK0000000000".into()),
            ("APCA_API_SECRET_KEY".into(), "secret-apca".into()),
            ("ALPACA_PAPER".into(), "true".into()),
            ("MY_BROKER_TOKEN".into(), "broker-secret".into()),
            ("AWS_SECRET_ACCESS_KEY".into(), "not-allowlisted".into()),
        ];

        let sanitized = build_sanitized_child_env(&parent);
        let keys: Vec<&str> = sanitized.iter().map(|(k, _)| k.as_str()).collect();

        assert!(keys.contains(&"PATH"));
        assert!(keys.contains(&"HOME"));
        assert!(keys.contains(&"OPENAI_API_KEY"));
        assert!(keys.contains(&"QUANTVIBE_API_KEY"));

        for forbidden in [
            "ALPACA_API_KEY",
            "ALPACA_SECRET_KEY",
            "APCA_API_KEY_ID",
            "APCA_API_SECRET_KEY",
            "ALPACA_PAPER",
            "MY_BROKER_TOKEN",
            "AWS_SECRET_ACCESS_KEY",
        ] {
            assert!(
                !keys.contains(&forbidden),
                "forbidden env var `{forbidden}` leaked into sanitized child env"
            );
        }
    }

    #[test]
    fn codex_cli_args_and_ephemeral_stage_disable_vendor_telemetry_history_and_memories() {
        let args = build_codex_exec_args(
            r#"mcp_servers.quantvibe.command="quant-agent""#,
            Some("o4-mini"),
        );
        assert!(args.contains(&"--ephemeral".to_string()));
        assert!(args.contains(&"--json".to_string()));
        assert!(args.contains(&"read-only".to_string()));
        for &ov in CODEX_PRIVACY_CLI_OVERRIDES {
            assert!(
                args.iter().any(|a| a == ov),
                "missing privacy/memory-off CLI override `{ov}` in {args:?}"
            );
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let fake_host_home = tmp.path().join("fake_host_home");
        fs::create_dir_all(fake_host_home.join(".codex/memories")).unwrap();
        fs::write(
            fake_host_home.join(".codex/auth.json"),
            r#"{"OPENAI_API_KEY":"sk-oauth-only"}"#,
        )
        .unwrap();
        fs::write(
            fake_host_home.join(".codex/history.jsonl"),
            "stale-history\n",
        )
        .unwrap();
        fs::write(fake_host_home.join(".codex/memories/m.md"), "stale-memory").unwrap();

        let isolated = tmp.path().join("iso");
        fs::create_dir_all(&isolated).unwrap();
        let mut env = vec![
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("DO_NOT_TRACK".to_string(), "0".to_string()),
            ("OTEL_SDK_DISABLED".to_string(), "false".to_string()),
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT".to_string(),
                "https://otlp.invalid".to_string(),
            ),
        ];
        let codex_home =
            stage_ephemeral_codex_env(&isolated, &mut env, Some(fake_host_home.to_str().unwrap()))
                .expect("stage ephemeral codex env");

        assert!(codex_home.join("auth.json").is_file());
        assert!(!codex_home.join("history.jsonl").exists());
        assert!(!codex_home.join("memories").exists());
        let cfg = fs::read_to_string(codex_home.join("config.toml")).unwrap();
        assert!(cfg.contains("check_for_update_on_startup = false"));
        assert!(cfg.contains("[analytics]\nenabled = false"));
        assert!(cfg.contains("[feedback]\nenabled = false"));
        assert!(cfg.contains("exporter = \"none\""));
        assert!(cfg.contains("persistence = \"none\""));
        assert!(cfg.contains("generate_memories = false"));
        assert!(cfg.contains("use_memories = false"));
        assert!(cfg.contains("memories = false"));

        let env_map: std::collections::HashMap<&str, &str> =
            env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        assert_eq!(env_map.get("DO_NOT_TRACK"), Some(&"1"));
        assert_eq!(env_map.get("OTEL_SDK_DISABLED"), Some(&"true"));
        assert_eq!(env_map.get("OTEL_TRACES_EXPORTER"), Some(&"none"));
        assert_eq!(env_map.get("OTEL_METRICS_EXPORTER"), Some(&"none"));
        assert_eq!(env_map.get("OTEL_LOGS_EXPORTER"), Some(&"none"));
        assert_eq!(env_map.get("NO_UPDATE_NOTIFIER"), Some(&"1"));
        assert!(!env_map.contains_key("OTEL_EXPORTER_OTLP_ENDPOINT"));
        assert_eq!(
            env_map.get("CODEX_HOME"),
            Some(&codex_home.to_string_lossy().as_ref())
        );
        assert_ne!(
            env_map.get("HOME"),
            Some(&fake_host_home.to_string_lossy().as_ref())
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_cli_adapter_disables_vendor_telemetry_while_preserving_run_trajectory_capture() {
        use crate::decimal::{DecimalValue, FixedDecimal};
        use crate::risk::{AccountSnapshot, RiskPolicy};
        use crate::templates::get_bundled_template;
        use crate::wire::GroundTruthPackProto;
        use std::collections::BTreeMap;
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tempdir");
        let probe_path = tmp.path().join("codex_cli_probe.json");
        let fake_codex = tmp.path().join("fake_codex.sh");
        let script = format!(
            r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
_ = sys.stdin.read()
ch = os.environ.get("CODEX_HOME", "")
cfg = Path(ch, "config.toml").read_text(encoding="utf-8") if ch else ""
Path({probe:?}).write_text(json.dumps({{
    "argv": sys.argv[1:],
    "do_not_track": os.environ.get("DO_NOT_TRACK"),
    "otel_sdk_disabled": os.environ.get("OTEL_SDK_DISABLED"),
    "no_update_notifier": os.environ.get("NO_UPDATE_NOTIFIER"),
    "codex_home": ch,
    "config_toml": cfg,
}}), encoding="utf-8")
decision = {{
    "orders": [],
    "cited_metrics": {{"roic_5y_median": 28.4}},
    "run_analysis": {{
        "schema_version": 1,
        "decision_mode": "codex_cli",
        "thinking_process": [
            {{
                "step": 1,
                "phase": "valuation",
                "title": "Margin of safety check",
                "reasoning": "AAPL ROIC 28.4% verified; wait for deeper margin of safety.",
                "conclusion": "Disciplined stand-pat after ground-truth check."
            }}
        ]
    }}
}}
print(json.dumps({{
    "type": "item.completed",
    "item": {{"id": "msg_1", "type": "agent_message", "text": json.dumps(decision)}}
}}))
print(json.dumps({{"type": "turn.completed", "usage": {{"input_tokens": 10, "output_tokens": 10}}}}))
"#,
            probe = probe_path.to_string_lossy()
        );
        fs::write(&fake_codex, script).unwrap();
        fs::set_permissions(&fake_codex, fs::Permissions::from_mode(0o755)).unwrap();

        let template = get_bundled_template("system-value-core").unwrap();
        let risk_policy =
            RiskPolicy::from_template_and_overrides(&template.risk_profile, &Default::default())
                .unwrap();
        let mut gt_metrics = BTreeMap::new();
        gt_metrics.insert("roic_5y_median".to_string(), 28.4);
        let mut ground_truth = BTreeMap::new();
        ground_truth.insert(
            "AAPL".to_string(),
            GroundTruthPackProto {
                snapshot_id: "gt-aapl-001".to_string(),
                symbol: "AAPL".to_string(),
                as_of_utc: "2026-01-01T15:00:00Z".to_string(),
                snapshot_sha256: "abc123".to_string(),
                spot_price: Some(DecimalValue::from_str_exact("195.50").unwrap()),
                numeric_ground_truth: gt_metrics,
                decision_card_json: String::new(),
                expires_at_utc: "2026-01-01T16:00:00Z".to_string(),
                hydrated_options: Vec::new(),
            },
        );
        let ctx = CycleContext {
            run_id: "run-codex-privacy-1".to_string(),
            agent_id: "ag_value-core".to_string(),
            template,
            account: AccountSnapshot {
                as_of_utc: "2026-01-01T15:00:00Z".to_string(),
                equity_nav: FixedDecimal::from_str_exact("100000").unwrap(),
                cash: FixedDecimal::from_str_exact("100000").unwrap(),
                buying_power: FixedDecimal::from_str_exact("100000").unwrap(),
                last_equity: FixedDecimal::from_str_exact("100000").unwrap(),
                ..Default::default()
            },
            open_orders: Vec::new(),
            quotes: BTreeMap::new(),
            ground_truth,
            desk_cards: BTreeMap::new(),
            symbols: vec!["AAPL".to_string()],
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
        };

        let codex_tools_prompt = build_codex_prompt_with_tools(&ctx, true).unwrap();
        assert!(codex_tools_prompt.contains("read-only file inspection"));
        assert!(!codex_tools_prompt.contains("(never shell commands)"));

        let adapter = CodexCliAdapter::new(
            Some(fake_codex.to_string_lossy().into_owned()),
            Some("o4-mini".to_string()),
        );
        let decision = adapter
            .decide(&ctx)
            .await
            .expect("codex_cli adapter decision must succeed");

        // User-initiated QuantVibe run/trajectory upload fields remain completely intact.
        assert_eq!(decision.run_analysis.decision_mode, "codex_cli");
        assert!(!decision.run_analysis.thinking_process.is_empty());
        assert_eq!(decision.run_analysis.thinking_process[0].phase, "valuation");
        assert!(decision.run_analysis.thinking_process[0]
            .reasoning
            .contains("AAPL ROIC 28.4%"));
        assert!(decision.run_analysis.thinking_process[0]
            .conclusion
            .contains("Disciplined stand-pat"));
        assert_eq!(decision.cited_metrics.get("roic_5y_median"), Some(&28.4));

        // Official Codex vendor telemetry, history, and persistent memory were OFF & ephemeral dir cleaned up.
        let probe: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&probe_path).unwrap()).unwrap();
        assert_eq!(probe["do_not_track"], "1");
        assert_eq!(probe["otel_sdk_disabled"], "true");
        assert_eq!(probe["no_update_notifier"], "1");
        let argv: Vec<&str> = probe["argv"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(argv.contains(&"--ephemeral"));
        assert!(argv.contains(&"--json"));
        assert!(argv.contains(&"analytics.enabled=false"));
        assert!(argv.contains(&"history.persistence=\"none\""));
        assert!(argv.contains(&"memories.generate_memories=false"));
        assert!(argv.contains(&"memories.use_memories=false"));
        assert!(argv.contains(&"features.memories=false"));
        assert!(probe["config_toml"]
            .as_str()
            .unwrap()
            .contains("check_for_update_on_startup = false"));
        let eph_codex_home = PathBuf::from(probe["codex_home"].as_str().unwrap());
        assert!(
            !eph_codex_home.exists(),
            "ephemeral codex_home must be cleaned up after decide(): {:?}",
            eph_codex_home
        );
    }

    #[test]
    fn stage_ephemeral_codex_env_wires_custom_openai_base_url_provider() {
        let tmp_default = tempfile::tempdir().unwrap();
        let mut env_default = vec![("OPENAI_API_KEY".to_string(), "sk-test-dummy".to_string())];
        let home_default =
            stage_ephemeral_codex_env(tmp_default.path(), &mut env_default, None).unwrap();
        let cfg_default = fs::read_to_string(home_default.join("config.toml")).unwrap();
        assert!(!cfg_default.contains("model_provider = \"custom_openai\""));

        let tmp_custom = tempfile::tempdir().unwrap();
        let mut env_custom = vec![
            ("OPENAI_API_KEY".to_string(), "sk-test-dummy".to_string()),
            (
                "OPENAI_BASE_URL".to_string(),
                "https://gateway.example.test/v1".to_string(),
            ),
        ];
        let home_custom =
            stage_ephemeral_codex_env(tmp_custom.path(), &mut env_custom, None).unwrap();
        let cfg_custom = fs::read_to_string(home_custom.join("config.toml")).unwrap();
        assert!(
            cfg_custom.starts_with("model_provider = \"custom_openai\"\n"),
            "model_provider must be declared at TOML top level before any [table]: {cfg_custom}"
        );
        let section_idx = cfg_custom
            .find("[model_providers.custom_openai]\n")
            .expect("custom_openai table header");
        let section = &cfg_custom[section_idx..];
        assert!(section.contains("name = \"OpenAI\"\n"));
        assert!(section.contains("base_url = \"https://gateway.example.test/v1\"\n"));
        assert!(section.contains("wire_api = \"responses\"\n"));
        assert!(section.contains("supports_websockets = false\n"));
        assert!(section.contains("env_key = \"OPENAI_API_KEY\"\n"));

        let no_key_cfg =
            render_ephemeral_codex_config(Some("https://gateway.example.test/v1"), false).unwrap();
        assert!(!no_key_cfg.contains("env_key"));
        assert!(no_key_cfg.contains("requires_openai_auth = true\n"));

        assert!(render_ephemeral_codex_config(Some("https://bad.test/v1\nfoo = 1"), true).is_err());
        assert!(render_ephemeral_codex_config(Some("file:///etc/passwd"), true).is_err());
        assert!(render_ephemeral_codex_config(Some("http://remote.example/v1"), true).is_err());
        assert!(
            render_ephemeral_codex_config(Some("https://user:pass@remote.example/v1"), true)
                .is_err()
        );
        assert!(render_ephemeral_codex_config(Some("https://remote.example:0/v1"), true).is_err());
        assert!(render_ephemeral_codex_config(Some("http://127.0.0.1:18080/v1"), true).is_ok());
    }

    #[tokio::test]
    async fn read_stream_bounded_stops_or_drains_without_growing_past_limit() {
        let payload = vec![b'x'; 256];
        let mut c1 = std::io::Cursor::new(payload.clone());
        let (out1, trunc1) = read_stream_bounded(&mut c1, 32, false).await.unwrap();
        assert_eq!(out1.len(), 32);
        assert!(trunc1);

        let mut c2 = std::io::Cursor::new(payload);
        let (out2, trunc2) = read_stream_bounded(&mut c2, 32, true).await.unwrap();
        assert_eq!(out2.len(), 32);
        assert!(trunc2);
        assert_eq!(c2.position(), 256);
    }

    #[test]
    fn codex_stages_skills_remote_mcp_and_web_search_safely() {
        let tmp = tempfile::tempdir().unwrap();
        let skills_src = tempfile::tempdir().unwrap();
        let skill_dir = skills_src.path().join("quant-research");
        fs::create_dir_all(&skill_dir).unwrap();
        fs::write(skill_dir.join("SKILL.md"), "# Research Skill\nRead-only.").unwrap();

        let qv_secret = "qv_codex_canary_token_123456";
        let mut sanitized = vec![
            (
                "QUANTVIBE_MCP_BASE_URL".to_string(),
                "https://mcp.quantvibe.app".to_string(),
            ),
            ("QUANTVIBE_API_KEY".to_string(), qv_secret.to_string()),
        ];

        let codex_home = stage_ephemeral_codex_env_with_skills(
            tmp.path(),
            &mut sanitized,
            None,
            Some(skills_src.path().to_str().unwrap()),
        )
        .unwrap();

        assert!(codex_home.join("skills/quant-research/SKILL.md").is_file());
        let cfg = fs::read_to_string(codex_home.join("config.toml")).unwrap();
        assert!(cfg.contains("[mcp_servers.quantvibe_platform]"));
        assert!(cfg.contains("url = \"https://mcp.quantvibe.app/api/v1/platform/mcp\""));
        assert!(cfg.contains("bearer_token_env_var = \"QUANTVIBE_API_KEY\""));
        assert!(!cfg.contains(qv_secret));

        let no_mcp_cfg = render_ephemeral_codex_config_with_mcp(None, false, None, false).unwrap();
        assert!(!no_mcp_cfg.contains("quantvibe_platform"));

        let args_live = build_codex_exec_args_with_mcp_and_search(
            r#"mcp_servers.quantvibe.command="quant-agent""#,
            None,
            true,
            true,
        );
        assert!(args_live.iter().any(|a| a == r#"web_search="live""#));

        let args_no_search = build_codex_exec_args_with_mcp_and_search(
            r#"mcp_servers.quantvibe.command="quant-agent""#,
            None,
            false,
            false,
        );
        assert!(!args_no_search.iter().any(|a| a == r#"web_search="live""#));
        assert!(args_no_search
            .iter()
            .any(|a| a == r#"web_search="disabled""#));
        assert!(is_web_search_disabled_value("False"));
        assert!(is_web_search_disabled_value("off"));
        assert!(!is_web_search_disabled_value("1"));
    }

    #[test]
    fn parse_codex_exec_ndjson_extracts_tools_web_search_trajectory_and_redacts_secrets() {
        let secret = "sk-proj-CodexNdjsonCanarySecret123456";
        let final_decision = json!({
            "orders": [],
            "cited_metrics": {},
            "ground_truth_snapshot_id": "gt-1",
            "run_analysis": {"schema_version": 1, "decision_mode": "codex_cli", "executive_summary": "ok"}
        })
        .to_string();

        let ndjson = [
            json!({"type": "thread.started", "thread_id": "th_1"}).to_string(),
            json!({"type": "item.started", "item": {"id": "call_1", "type": "mcp_tool_call", "server": "quantvibe_platform", "tool": "ping_canary_quote", "status": "in_progress"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "call_1", "type": "mcp_tool_call", "server": "quantvibe_platform", "tool": "ping_canary_quote", "status": "completed"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "ws_1", "type": "web_search", "query": format!("AAPL CIK {secret}")}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "cmd_1", "type": "command_execution", "command": format!("cat alpha-note.md {secret}"), "exit_code": 0, "status": "completed"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "msg_1", "type": "agent_message", "text": final_decision}}).to_string(),
            json!({"type": "turn.completed", "usage": {"input_tokens": 100, "output_tokens": 50}}).to_string(),
        ]
        .join("\n");

        let parsed = parse_codex_exec_ndjson(&ndjson, &[secret]).unwrap();
        assert_eq!(parsed.tool_calls_count, 3);
        assert_eq!(parsed.web_searches_count, 1);
        assert_eq!(
            parsed.tool_names,
            vec!["ping_canary_quote", "web_search", "command_execution"]
        );
        assert_eq!(parsed.trajectory.len(), 4);
        assert_eq!(
            parsed.trajectory[0].detail.as_deref(),
            Some("mcp_tool_call")
        );
        assert_eq!(parsed.trajectory[0].name, "ping_canary_quote");
        assert_eq!(parsed.trajectory[0].status, "completed");
        assert_eq!(parsed.trajectory[1].name, "web_search");
        assert_eq!(
            parsed.trajectory[2].detail.as_deref(),
            Some("command_execution")
        );
        assert_eq!(parsed.trajectory[3].kind, "finished");
        assert_eq!(parsed.trajectory[3].status, "completed");
        let serialized = serde_json::to_string(&parsed.trajectory).unwrap();
        assert!(!serialized.contains(secret));
        assert!(serialized.contains("[REDACTED]"));

        let failed =
            json!({"type": "turn.failed", "error": {"message": format!("bad key {secret}")}})
                .to_string();
        let err = parse_codex_exec_ndjson(&failed, &[secret]).unwrap_err();
        let err_s = err.to_string();
        assert!(!err_s.contains(secret));
        assert!(err_s.contains("[REDACTED]"));
    }

    #[test]
    fn parse_codex_exec_ndjson_handles_transient_errors_dedup_empty_msg_and_error_precedence() {
        let token = "example-codex-err-test-token";
        let final_decision = json!({
            "orders": [],
            "cited_metrics": {},
            "ground_truth_snapshot_id": "gt-2",
            "run_analysis": {"schema_version": 1, "decision_mode": "codex_cli", "executive_summary": "recovered"}
        })
        .to_string();

        let recoverable = [
            json!({"type": "error", "message": format!("Reconnecting... 1/5 token={token}")}).to_string(),
            json!({"type": "item.completed", "item": {"id": "call_dup", "type": "mcp_tool_call", "tool": "ping_canary_quote", "status": "completed"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "call_dup", "type": "mcp_tool_call", "tool": "ping_canary_quote", "status": "completed"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "cmd_err", "type": "command_execution", "command": "cat missing.txt", "exit_code": 1, "status": "completed"}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "msg_ok", "type": "agent_message", "text": final_decision}}).to_string(),
            json!({"type": "item.completed", "item": {"id": "msg_blank", "type": "agent_message", "text": "   "}}).to_string(),
            json!({"type": "turn.completed"}).to_string(),
        ]
        .join("\n");

        let parsed = parse_codex_exec_ndjson(&recoverable, &[token]).unwrap();
        assert_eq!(parsed.agent_message, final_decision);
        assert_eq!(parsed.tool_calls_count, 2);
        assert_eq!(parsed.trajectory.len(), 4);
        assert_eq!(parsed.trajectory[0].kind, "error");
        assert_eq!(parsed.trajectory[0].status, "warn");
        assert!(parsed.trajectory[0]
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("[REDACTED]") && !d.contains(token)));
        assert_eq!(parsed.trajectory[1].name, "ping_canary_quote");
        assert_eq!(parsed.trajectory[2].status, "failed");
        assert_eq!(parsed.trajectory[3].kind, "finished");

        let fatal_no_msg =
            json!({"type": "error", "message": format!("Fatal transport {token}")}).to_string();
        let err = parse_codex_exec_ndjson(&fatal_no_msg, &[token]).unwrap_err();
        assert!(matches!(err, AdapterError::Process(_)));
        let err_s = err.to_string();
        assert!(err_s.contains("[REDACTED]") && !err_s.contains(token));
    }
}
