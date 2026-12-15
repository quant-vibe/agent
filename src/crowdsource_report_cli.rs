//! CLI entrypoint (`quant-agent report`), symlink-safe `0600` local report storage,
//! read-only report listing (`GET /v1/reports/local`), and Markdown rendering.

use crate::broker::Broker;
use crate::config::load_effective_config;
use crate::crowdsource_report::{
    compute_report_jitter_secs, load_local_portfolio_snapshot, lookup_cached_ticker_report,
    poll_and_join_pending_consensus_rounds, resolve_reports_state_dir,
    run_personalized_portfolio_layer1, run_ticker_crowdsource_layer2, validate_cadence,
    validate_report_date, DeterministicPackBackend, Layer1ReportInput, LocalFillReviewStats,
    LocalPortfolioReport, LocalReportEntry, OpenAiVanillaBackend, PortfolioSummaryMetrics,
    SavedLocalReportPaths, TickerCrowdsourceConfig, TickerResearchBackend, VanillaLaunchSpec,
};
use crate::engine::{build_broker_from_config, CycleOptions};
use crate::secrets::{resolve_secret_or_env, SecretKeyName};
use crate::symbols::canonicalize_symbol;
use crate::ui_config::{apply_ui_overrides, UiOverridesStore};
use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use clap::Args;
use prost::Message;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::NamedTempFile;

const DEFAULT_JITTER_WINDOW_SECS: u64 = 2700;
const DEFAULT_JITTER_SPREAD_SECS: u64 = 120;
/// CLI arguments for `quant-agent report`.
#[derive(Debug, Args, Clone)]
pub struct ReportArgs {
    /// Optional path to `agent_config.txtpb`
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Report cadence (`daily` or `weekly`)
    #[arg(long, default_value = "daily")]
    pub cadence: String,
    /// Report date in `YYYY-MM-DD` (defaults to current UTC date)
    #[arg(long)]
    pub date: Option<String>,
    /// Comma-separated target ticker symbols (defaults to local holdings + watchlist)
    #[arg(long, value_delimiter = ',')]
    pub symbols: Vec<String>,
    /// Enable strict clean-room vanilla participation in Layer 2 crowdsourced ticker rounds
    #[arg(long, default_value_t = false)]
    pub vanilla_crowdsource: bool,
    /// Use the zero-LLM deterministic Ground-Truth Pack backend instead of calling an LLM provider
    #[arg(long, default_value_t = false)]
    pub deterministic_only: bool,
    /// Sleep deterministic-bucket + random-spread jitter before fetching/running reports
    #[arg(long, default_value_t = false)]
    pub jitter: bool,
    /// Deterministic jitter bucket window in seconds (default 2700 = 45m)
    #[arg(long, default_value_t = DEFAULT_JITTER_WINDOW_SECS)]
    pub jitter_window_secs: u64,
    /// Generate only the private Layer 1 report locally with zero outbound network calls
    #[arg(long, default_value_t = false)]
    pub local_only: bool,
    /// Poll pending peer consensus invitations and join eligible rounds (requires `--vanilla-crowdsource`)
    #[arg(long, default_value_t = false)]
    pub join_pending: bool,
}



/// Strictly read-only listing of saved Layer 1 portfolio reports (newest first).
/// Refuses symlinked report directories and skips symlinked leaf files.
pub fn list_local_reports(
    state_dir: &Path,
    cadence_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<LocalReportEntry>> {
    let cadences: Vec<&'static str> = match cadence_filter.map(str::trim).filter(|s| !s.is_empty())
    {
        Some(raw) => vec![validate_cadence(raw)?],
        None => vec!["daily", "weekly"],
    };
    let cap = limit.clamp(1, 100);
    reject_if_symlink(state_dir)?;
    let reports_root = state_dir.join("reports");
    if !path_exists_no_follow(&reports_root)? {
        return Ok(Vec::new());
    }
    reject_if_symlink(&reports_root)?;

    let mut entries = Vec::new();
    for cad in cadences {
        let dir = reports_root.join(cad);
        if !path_exists_no_follow(&dir)? {
            continue;
        }
        reject_if_symlink(&dir)?;
        for item in fs::read_dir(&dir)
            .with_context(|| format!("failed reading reports directory {}", dir.display()))?
        {
            let item = item?;
            let path = item.path();
            if item.file_type()?.is_symlink() || !item.file_type()?.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(date_stem) = name.strip_suffix(".json") else {
                continue;
            };
            if validate_report_date(date_stem).is_err() {
                continue;
            }
            let raw = fs::read_to_string(&path)
                .with_context(|| format!("failed reading local report {}", path.display()))?;
            let report: LocalPortfolioReport = serde_json::from_str(&raw)
                .with_context(|| format!("corrupt local report JSON {}", path.display()))?;
            let is_reg = |ext: &str| {
                fs::symlink_metadata(dir.join(format!("{date_stem}.{ext}")))
                    .map(|m| m.file_type().is_file())
                    .unwrap_or(false)
            };
            entries.push(LocalReportEntry {
                cadence: cad.to_owned(),
                report_date: date_stem.to_owned(),
                generated_at_utc: report.generated_at_utc.clone(),
                relative_json_path: format!("{cad}/{date_stem}.json"),
                has_binpb: is_reg("binpb"),
                has_yaml: is_reg("yaml"),
                has_markdown: is_reg("md"),
                report,
            });
        }
    }
    entries.sort_by(|a, b| {
        b.report_date
            .cmp(&a.report_date)
            .then_with(|| b.generated_at_utc.cmp(&a.generated_at_utc))
            .then_with(|| a.cadence.cmp(&b.cadence))
    });
    entries.truncate(cap);
    Ok(entries)
}

/// CLI entrypoint for `quant-agent report`.
pub async fn handle_report(args: ReportArgs) -> Result<()> {
    let cadence = validate_cadence(&args.cadence)?;
    let report_date = match args.date.as_deref() {
        Some(raw) => {
            validate_report_date(raw)?;
            raw.trim().to_owned()
        }
        None => Utc::now().format("%Y-%m-%d").to_string(),
    };
    if args.join_pending && (args.local_only || !args.vanilla_crowdsource) {
        bail!("--join-pending requires --vanilla-crowdsource and cannot be combined with --local-only");
    }

    let (mut cfg, _) = load_effective_config(args.config.as_deref())?;
    if let Ok(ov) = UiOverridesStore::from_config(&cfg).load() {
        apply_ui_overrides(&mut cfg, &ov);
    }

    if args.jitter {
        let delay = compute_report_jitter_secs(
            &cfg.agent_id,
            cadence,
            &report_date,
            args.jitter_window_secs,
            DEFAULT_JITTER_SPREAD_SECS,
        );
        tracing::info!(delay_secs = delay, cadence, report_date, "applying report cron jitter");
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }

    let api_key = resolve_secret_or_env(SecretKeyName::QuantvibeApiKey);
    let mut joined_count = 0usize;
    let mut ticker_reports = BTreeMap::new();

    let build_crowdsource = |key: String| -> Result<(TickerCrowdsourceConfig, Box<dyn TickerResearchBackend>)> {
        let (model_id, backend): (String, Box<dyn TickerResearchBackend>) = if args.deterministic_only
        {
            let b = DeterministicPackBackend::default();
            (b.model_id.clone(), Box::new(b))
        } else {
            let ai_key = resolve_secret_or_env(SecretKeyName::AgentAiApiKey)
                .ok_or_else(|| anyhow!("AGENT_AI_API_KEY / OPENAI_API_KEY is required (or pass --deterministic-only)"))?;
            let b = OpenAiVanillaBackend::new(&cfg.openai_base_url, &cfg.openai_model, ai_key)?;
            (cfg.openai_model.clone(), Box::new(b))
        };
        let spec = VanillaLaunchSpec::from_agent_config(
            &cfg,
            model_id,
            &cfg.openai_base_url,
            Vec::new(),
            Vec::new(),
        );
        let mut cs_cfg = TickerCrowdsourceConfig::new(
            &cfg.api_base_url,
            key,
            args.vanilla_crowdsource,
            spec,
        );
        cs_cfg.upload_policy = cfg.upload_policy;
        cs_cfg.allowed_upload_hosts = cfg.allowed_upload_hosts.clone();
        cs_cfg.agent_room_url = cfg.agent_room_url.clone();
        cs_cfg.agent_room_api_key = cfg.agent_room_api_key.clone();
        cs_cfg.agent_room_id = cfg.agent_room_id.clone();
        Ok((cs_cfg, backend))
    };

    if args.join_pending {
        let key = api_key
            .clone()
            .ok_or_else(|| anyhow!("QUANTVIBE_API_KEY is required for --join-pending"))?;
        let (cs_cfg, backend) = build_crowdsource(key)?;
        let outcomes = poll_and_join_pending_consensus_rounds(&cs_cfg, backend.as_ref()).await?;
        joined_count = outcomes.iter().filter(|o| o.result.is_ok()).count();
    }

    let broker_opts = CycleOptions {
        dry_run: true,
        no_telemetry: true,
        allow_live: false,
        now_override: None,
    };
    let (broker_acct, broker_fills) = match build_broker_from_config(&cfg, broker_opts) {
        Ok(broker) => {
            let acct = Broker::get_account_snapshot(broker.as_ref()).await.ok();
            let fills = Broker::list_recent_fills(broker.as_ref(), None)
                .await
                .unwrap_or_default();
            (acct, fills)
        }
        Err(_) => (None, Vec::new()),
    };
    let portfolio = load_local_portfolio_snapshot(&cfg, broker_acct.as_ref(), &broker_fills);

    let symbols: Vec<String> = if !args.symbols.is_empty() {
        args.symbols
            .iter()
            .map(|s| canonicalize_symbol(s))
            .filter(|s| !s.is_empty())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    } else {
        portfolio
            .holdings
            .iter()
            .map(|h| h.symbol.clone())
            .chain(portfolio.watchlist.iter().cloned())
            .filter(|s| !s.is_empty())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    };

    if !args.local_only {
        if let Some(key) = api_key.clone() {
            if args.vanilla_crowdsource {
                let (cs_cfg, backend) = build_crowdsource(key)?;
                for sym in &symbols {
                    let res = run_ticker_crowdsource_layer2(
                        &cs_cfg,
                        sym,
                        cadence,
                        &report_date,
                        backend.as_ref(),
                    )
                    .await?;
                    ticker_reports.insert(sym.clone(), res.report);
                }
            } else {
                for sym in &symbols {
                    if let Ok((status, lookup)) = lookup_cached_ticker_report(
                        &cfg.api_base_url,
                        &key,
                        cfg.upload_policy,
                        &cfg.allowed_upload_hosts,
                        sym,
                        cadence,
                        &report_date,
                    )
                    .await
                    {
                        if status == reqwest::StatusCode::OK
                            && lookup.status.eq_ignore_ascii_case("hit")
                        {
                            if let Some(rep) = lookup.report {
                                ticker_reports.insert(sym.clone(), rep);
                            }
                        }
                    }
                }
            }
        } else if args.vanilla_crowdsource {
            bail!("QUANTVIBE_API_KEY is required for --vanilla-crowdsource");
        }
    }

    let state_dir = resolve_reports_state_dir(&cfg);
    let layer1 = run_personalized_portfolio_layer1(&Layer1ReportInput {
        agent_id: cfg.agent_id.clone(),
        cadence: cadence.to_owned(),
        report_date: report_date.clone(),
        state_dir,
        api_base_url: (!args.local_only).then(|| cfg.api_base_url.clone()),
        api_key: (!args.local_only).then_some(api_key).flatten(),
        upload_policy: cfg.upload_policy,
        allowed_upload_hosts: cfg.allowed_upload_hosts.clone(),
        portfolio,
        ticker_reports,
    })
    .await?;

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "cadence": cadence,
            "report_date": report_date,
            "local_only": args.local_only,
            "joined_pending_rounds": joined_count,
            "binpb_path": layer1.paths.binpb_path,
            "json_path": layer1.paths.json_path,
            "yaml_path": layer1.paths.yaml_path,
            "markdown_path": layer1.paths.markdown_path,
            "risk_alerts_count": layer1.report.risk_alerts.len(),
        }))?
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Local persistence & formatting helpers
// ---------------------------------------------------------------------------

/// Deterministically renders any `Serialize` Protobuf report struct as YAML (derived via JSON value).
pub fn encode_report_yaml<T: Serialize>(value: &T) -> Result<String> {
    let json_val = serde_json::to_value(value).context("failed converting report to JSON value")?;
    let mut out = String::new();
    write_yaml_value(&json_val, 0, &mut out)?;
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
}

fn is_safe_yaml_bare_str(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || !(bytes[0].is_ascii_alphabetic() || matches!(bytes[0], b'_' | b'/')) {
        return false;
    }
    if bytes.last() == Some(&b' ')
        || matches!(
            s.to_ascii_lowercase().as_str(),
            "null" | "true" | "false" | "yes" | "no" | "on" | "off"
        )
    {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b' '))
}

fn format_yaml_scalar(s: &str) -> Result<String> {
    if is_safe_yaml_bare_str(s) {
        Ok(s.to_owned())
    } else {
        serde_json::to_string(s).context("failed quoting YAML scalar")
    }
}

fn format_yaml_key(k: &str) -> Result<String> {
    if !k.is_empty()
        && k.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        && !matches!(
            k.to_ascii_lowercase().as_str(),
            "null" | "true" | "false" | "yes" | "no" | "on" | "off"
        )
    {
        Ok(k.to_owned())
    } else {
        serde_json::to_string(k).context("failed quoting YAML key")
    }
}

fn write_yaml_value(val: &Value, indent: usize, out: &mut String) -> Result<()> {
    let pad = " ".repeat(indent);
    match val {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => out.push_str(&format_yaml_scalar(s)?),
        Value::Array(arr) if arr.is_empty() => out.push_str("[]"),
        Value::Array(arr) => {
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    out.push('\n');
                }
                match item {
                    Value::Object(map) if !map.is_empty() => {
                        out.push_str(&pad);
                        out.push_str("- ");
                        write_yaml_map(map, indent + 2, true, out)?;
                    }
                    Value::Array(inner) if !inner.is_empty() => {
                        out.push_str(&pad);
                        out.push_str("-\n");
                        write_yaml_value(item, indent + 2, out)?;
                    }
                    _ => {
                        out.push_str(&pad);
                        out.push_str("- ");
                        write_yaml_value(item, indent + 2, out)?;
                    }
                }
            }
        }
        Value::Object(map) if map.is_empty() => out.push_str("{}"),
        Value::Object(map) => write_yaml_map(map, indent, false, out)?,
    }
    Ok(())
}

fn write_yaml_map(
    map: &serde_json::Map<String, Value>,
    indent: usize,
    inline_first: bool,
    out: &mut String,
) -> Result<()> {
    let pad = " ".repeat(indent);
    for (i, (k, v)) in map.iter().enumerate() {
        if i > 0 {
            out.push('\n');
            out.push_str(&pad);
        } else if !inline_first {
            out.push_str(&pad);
        }
        out.push_str(&format_yaml_key(k)?);
        match v {
            Value::Array(a) if !a.is_empty() => {
                out.push_str(":\n");
                write_yaml_value(v, indent + 2, out)?;
            }
            Value::Object(m) if !m.is_empty() => {
                out.push_str(":\n");
                write_yaml_value(v, indent + 2, out)?;
            }
            _ => {
                out.push_str(": ");
                write_yaml_value(v, indent + 2, out)?;
            }
        }
    }
    Ok(())
}

pub(super) fn persist_local_report(
    state_dir: &Path,
    cadence: &str,
    report_date: &str,
    report: &LocalPortfolioReport,
    markdown: &str,
) -> Result<SavedLocalReportPaths> {
    reject_if_symlink(state_dir)?;
    ensure_dir_no_symlink_0700(state_dir)?;
    let reports_dir = state_dir.join("reports");
    ensure_dir_no_symlink_0700(&reports_dir)?;
    let cadence_dir = reports_dir.join(cadence);
    ensure_dir_no_symlink_0700(&cadence_dir)?;

    let binpb_path = cadence_dir.join(format!("{report_date}.binpb"));
    let json_path = cadence_dir.join(format!("{report_date}.json"));
    let yaml_path = cadence_dir.join(format!("{report_date}.yaml"));
    let markdown_path = cadence_dir.join(format!("{report_date}.md"));
    let binpb_bytes = report.encode_to_vec();
    let json_bytes = serde_json::to_vec_pretty(report)?;
    let yaml_bytes = encode_report_yaml(report)?.into_bytes();
    write_file_no_symlink_0600(&cadence_dir, &binpb_path, &binpb_bytes)?;
    write_file_no_symlink_0600(&cadence_dir, &json_path, &json_bytes)?;
    write_file_no_symlink_0600(&cadence_dir, &yaml_path, &yaml_bytes)?;
    write_file_no_symlink_0600(&cadence_dir, &markdown_path, markdown.as_bytes())?;
    Ok(SavedLocalReportPaths {
        binpb_path,
        json_path,
        yaml_path,
        markdown_path,
    })
}

fn path_exists_no_follow(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn reject_if_symlink(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("refusing symlinked report path {}", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn ensure_dir_no_symlink_0700(dir: &Path) -> io::Result<()> {
    reject_if_symlink(dir)?;
    if !path_exists_no_follow(dir)? {
        fs::create_dir_all(dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
        }
    }
    let meta = fs::symlink_metadata(dir)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("report path is not a regular directory: {}", dir.display()),
        ));
    }
    Ok(())
}

fn write_file_no_symlink_0600(parent: &Path, target: &Path, bytes: &[u8]) -> io::Result<()> {
    reject_if_symlink(parent)?;
    reject_if_symlink(target)?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o600))?;
    }
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    reject_if_symlink(target)?;
    tmp.persist(target).map_err(|e| e.error)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(target, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

pub(super) fn render_layer1_markdown(r: &LocalPortfolioReport) -> String {
    let default_summary = PortfolioSummaryMetrics::default();
    let s = r.portfolio_summary.as_ref().unwrap_or(&default_summary);
    let default_fills = LocalFillReviewStats::default();
    let fs_stats = r.recent_fill_stats.as_ref().unwrap_or(&default_fills);
    let mut md = format!(
        "# Personalized {} Portfolio Report — {}\n\n\
         _Agent: `{}` · Private local-only artifact (never uploaded)_\n\n\
         ## Macro Regime\n",
        r.cadence, r.report_date, r.agent_id
    );
    match &r.macro_regime {
        Some(m) => md.push_str(&format!(
            "- **Regime:** {}\n- **Title:** {}\n- **Summary:** {}\n\n",
            if m.regime.is_empty() { "unspecified" } else { &m.regime },
            m.title,
            m.summary
        )),
        None => md.push_str("- Macro report unavailable or skipped (`--local-only`).\n\n"),
    }
    md.push_str(&format!(
        "## Portfolio Snapshot\n\
         - Equity NAV: ${:.2}\n\
         - Cash: ${:.2} ({:.1}%)\n\
         - Invested: ${:.2} ({:.1}%)\n\
         - Realized P&L: ${:.2} · Unrealized P&L: ${:.2}\n\n\
         ## Holdings vs Layer 2 Consensus\n",
        s.equity_nav_usd,
        s.cash_usd,
        s.cash_pct,
        s.invested_usd,
        s.invested_pct,
        s.realized_pnl_usd,
        s.unrealized_pnl_usd
    ));
    if r.holding_assessments.is_empty() {
        md.push_str("- No open holdings.\n");
    } else {
        md.push_str("| Symbol | Qty | Avg Cost | Mark | Weight | Unrl P&L | Consensus | Alignment |\n");
        md.push_str("| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |\n");
        for h in &r.holding_assessments {
            md.push_str(&format!(
                "| {} | {:.4} | ${:.2} | ${:.2} | {:.1}% | ${:.2} ({:.1}%) | {} | {} |\n",
                h.symbol,
                h.quantity,
                h.avg_cost_usd,
                h.mark_price_usd,
                h.weight_pct,
                h.unrealized_pnl_usd,
                h.unrealized_pnl_pct,
                h.consensus_stance.as_deref().unwrap_or("n/a"),
                h.alignment
            ));
        }
    }
    md.push_str(&format!(
        "\n## Recent AI Trader Fill Review\n\
         - Buys: {} · Sells: {} · Total Notional: ${:.2} · Net Realized P&L: ${:.2}\n",
        fs_stats.buy_count,
        fs_stats.sell_count,
        fs_stats.total_notional_usd,
        fs_stats.net_realized_pnl_usd
    ));
    for f in r.recent_fill_review.iter().take(15) {
        md.push_str(&format!(
            "- {} {} {:.4} {} @ ${:.2} (realized ${:.2}) — {}\n",
            f.executed_at_utc, f.side, f.quantity, f.symbol, f.fill_price_usd, f.realized_pnl_usd, f.rationale
        ));
    }
    md.push_str("\n## Concentration & Risk Alerts\n");
    if r.risk_alerts.is_empty() {
        md.push_str("- None.\n");
    } else {
        for alert in &r.risk_alerts {
            md.push_str(&format!("- {alert}\n"));
        }
    }
    md
}
