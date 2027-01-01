//! Controlled Historical MCP Real-AI Benchmark Harness.
//!
//! Runs real AI API inference against strictly causal, checksummed historical datasets where the
//! model can ONLY retrieve external/market data through our mandate-scoped QuantVibe MCP server.
//! Emits full MCP tool transcripts, 1x/2x cost-adjusted benchmark results, multi-trial stochastic
//! dispersion statistics, `trader_evidence`-compatible paired artifacts, and byte-exact offline
//! transcript replay verification.

mod ai_client;
mod artifacts;
mod controlled_mcp;
mod dataset;
mod execution;
#[path = "../shared/fingerprint.rs"]
mod fingerprint;
mod fs_safe;
mod mandate_scope;
mod mcp_http;
mod portfolio;
mod replay;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_cli;
#[cfg(test)]
mod tests_e2e;
#[cfg(test)]
mod tests_replay;

use ai_client::{build_hardened_openai_client, validate_ai_client_params, AiClientConfig};
use anyhow::{bail, ensure, Context, Result};
use artifacts::{
    verify_baseline_binding, write_arm_run_artifacts, write_paired_run_artifacts,
    PairedProvenanceMeta,
};
use clap::{Parser, Subcommand};
use controlled_mcp::{ControlledMcpServer, DEFAULT_HTTP_MAX_TRACE_ENTRIES};
use dataset::{parse_weekday_date, DatasetPack};
use execution::{run_arm_trial, ArmTrialTranscript};
use fs_safe::{read_regular_file, validate_fresh_private_output_dir, MAX_DATASET_FILE_BYTES};
use mcp_http::{default_loopback_ip, loopback_policy_note, start_loopback_http_server};
use portfolio::{build_benchmark_risk_policy, resolve_template, MAX_STARTING_CASH_USD};
use quant_agent::config::{DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL};
use quant_agent::mandate::Mandate;
use quant_agent::templates::ParsedTemplate;
use replay::replay_arm_transcript;
use serde_json::json;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

const MAX_TRIALS: usize = 25;

#[derive(Parser)]
#[command(
    name = "ai_benchmark",
    about = "Reproducible real-AI-API benchmark using strictly causal, mandate-scoped Controlled Historical MCP data"
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate a frozen Controlled Historical Dataset Pack (inputs.sha256, schema, causal bounds) offline.
    ValidateDataset {
        #[arg(long)]
        dataset: PathBuf,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Serve the strictly causal, mandate-scoped Controlled Historical MCP server on loopback HTTP.
    ServeMcp {
        #[arg(long)]
        dataset: PathBuf,
        #[arg(long)]
        desk: String,
        #[arg(long = "as-of")]
        as_of: String,
        #[arg(long)]
        template: Option<String>,
        #[arg(long, default_value_t = default_loopback_ip())]
        bind: IpAddr,
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Environment variable holding bearer token (if omitted, generates an ephemeral token without printing it to logs; pass --token-env for client sharing).
        #[arg(long = "token-env")]
        token_env: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Run 1..N fresh real-AI-API trials for a single desk using ONLY Controlled Historical MCP tools.
    RunArm {
        #[arg(long)]
        dataset: PathBuf,
        #[arg(long)]
        desk: String,
        #[arg(long)]
        template: Option<String>,
        #[arg(long = "out-dir")]
        out_dir: PathBuf,
        #[arg(long, default_value = DEFAULT_OPENAI_MODEL)]
        model: String,
        #[arg(long = "openai-base-url", default_value = DEFAULT_OPENAI_BASE_URL)]
        openai_base_url: String,
        #[arg(long = "api-key-env", default_value = "OPENAI_API_KEY")]
        api_key_env: String,
        #[arg(long, default_value_t = 0.0)]
        temperature: f64,
        #[arg(long)]
        seed: Option<u64>,
        #[arg(long, default_value_t = 1)]
        trials: usize,
        #[arg(long = "max-tool-rounds", default_value_t = 12)]
        max_tool_rounds: usize,
        #[arg(long = "timeout-secs", default_value_t = 120)]
        timeout_secs: u64,
        #[arg(long = "starting-cash", default_value_t = 100_000.0)]
        starting_cash: f64,
        /// Optional frozen baseline JSON (e.g. docs/studies/baselines/baseline-2026-12-23.json) to bind incumbent template SHA-256.
        #[arg(long = "baseline-file")]
        baseline_file: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Run a paired incumbent-vs-candidate real-AI benchmark on the identical frozen Controlled Historical MCP dataset.
    RunPaired {
        #[arg(long)]
        dataset: PathBuf,
        #[arg(long)]
        desk: String,
        #[arg(long = "before-template")]
        before_template: Option<String>,
        #[arg(long = "after-template")]
        after_template: String,
        #[arg(long = "out-dir")]
        out_dir: PathBuf,
        #[arg(long, default_value = DEFAULT_OPENAI_MODEL)]
        model: String,
        #[arg(long = "openai-base-url", default_value = DEFAULT_OPENAI_BASE_URL)]
        openai_base_url: String,
        #[arg(long = "api-key-env", default_value = "OPENAI_API_KEY")]
        api_key_env: String,
        #[arg(long, default_value_t = 0.0)]
        temperature: f64,
        #[arg(long)]
        seed: Option<u64>,
        #[arg(long, default_value_t = 2)]
        trials: usize,
        #[arg(long = "max-tool-rounds", default_value_t = 12)]
        max_tool_rounds: usize,
        #[arg(long = "timeout-secs", default_value_t = 120)]
        timeout_secs: u64,
        #[arg(long = "starting-cash", default_value_t = 100_000.0)]
        starting_cash: f64,
        #[arg(long = "baseline-file")]
        baseline_file: Option<PathBuf>,
        /// Optional provenance metadata to also emit trader_evidence-compatible study.json + execution.json
        /// when multi-trial outputs agree deterministically.
        #[arg(long = "before-source")]
        before_source: Option<String>,
        #[arg(long = "after-source")]
        after_source: Option<String>,
        #[arg(long = "attempted-variants")]
        attempted_variants: Option<u32>,
        #[arg(long = "run-id")]
        run_id: Option<String>,
        #[arg(long = "verifier-id")]
        verifier_id: Option<String>,
        #[arg(long = "workspace-id")]
        workspace_id: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Offline byte-exact verification of a saved transcript against the frozen dataset and Controlled Historical MCP.
    ReplayTranscript {
        #[arg(long)]
        dataset: PathBuf,
        #[arg(long)]
        transcript: PathBuf,
        #[arg(long)]
        template: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
}

fn parse_desk(raw: &str) -> Result<Mandate> {
    Mandate::from_slug(raw).with_context(|| {
        format!("unsupported desk `{raw}`; expected `short-term-alpha` or `long-term-player`")
    })
}

fn read_env_secret(flag_name: &str, env_name: &str, purpose: &str) -> Result<String> {
    let trimmed = env_name.trim();
    ensure!(
        !trimmed.is_empty()
            && trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid {flag_name} variable name `{env_name}`"
    );
    std::env::var(trimmed).with_context(|| {
        format!("missing required {purpose} environment variable `{trimmed}` (fail-closed)")
    })
}

fn validate_bearer_token(raw: &str) -> Result<String> {
    ensure!(
        !raw.bytes().any(|b| b <= 0x1f || b >= 0x7f),
        "MCP bearer token cannot contain control or non-ASCII characters"
    );
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "MCP bearer token must be non-empty");
    ensure!(
        !trimmed.bytes().any(|b| b <= 0x20 || b >= 0x7f),
        "MCP bearer token cannot contain whitespace or non-ASCII characters"
    );
    Ok(trimmed.to_owned())
}

fn validate_trials(trials: usize) -> Result<()> {
    ensure!(
        (1..=MAX_TRIALS).contains(&trials),
        "--trials must be between 1 and {MAX_TRIALS} (got {trials})"
    );
    Ok(())
}

fn validate_starting_cash(starting_cash: f64) -> Result<()> {
    ensure!(
        starting_cash.is_finite() && (1_000.0..=MAX_STARTING_CASH_USD).contains(&starting_cash),
        "--starting-cash must be finite and within [1000.0, {MAX_STARTING_CASH_USD}]"
    );
    Ok(())
}

fn validate_template_matches_desk(
    mandate: Mandate,
    tpl: &ParsedTemplate,
    flag: &str,
) -> Result<()> {
    if let Some(tpl_mandate) = Mandate::from_slug(&tpl.slug) {
        ensure!(
            tpl_mandate == mandate,
            "{flag} template slug `{}` belongs to desk `{}` and cannot run on desk `{}`",
            tpl.slug,
            tpl_mandate.canonical_slug(),
            mandate.canonical_slug()
        );
    }
    Ok(())
}

fn shell_quote_arg(raw: &str) -> String {
    if !raw.is_empty()
        && raw.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b':' | b'@')
        })
    {
        raw.to_owned()
    } else {
        format!("'{}'", raw.replace('\'', "'\\''"))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    run_cli(Cli::parse()).await
}

pub(crate) async fn run_cli(cli: Cli) -> Result<()> {
    run_cli_with_repo_root(cli, None).await
}

pub(crate) async fn run_cli_with_repo_root(cli: Cli, repo_root_override: Option<&Path>) -> Result<()> {
    match cli.command {
        Command::ValidateDataset {
            dataset,
            json: as_json,
        } => {
            let pack = DatasetPack::load(&dataset)?;
            let summary = pack.validation_summary();
            if as_json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!(
                    "Dataset OK: id={} manifest_sha256={} sessions={} ({}..={}) anchor={} universe=[{}] friction_1x={}bps",
                    summary.dataset_id,
                    summary.dataset_manifest_sha256,
                    summary.session_count,
                    summary.first_session,
                    summary.last_session,
                    summary.anchor_session,
                    summary.universe.join(","),
                    summary.one_side_friction_bps
                );
            }
        }
        Command::ServeMcp {
            dataset,
            desk,
            as_of,
            template,
            bind,
            port,
            token_env,
            json: as_json,
        } => {
            ensure!(
                bind.is_loopback(),
                "serve-mcp refuses non-loopback bind address `{bind}`; use 127.0.0.1 or ::1"
            );
            let mandate = parse_desk(&desk)?;
            let as_of_date = parse_weekday_date(&as_of, "--as-of")?;
            let tpl_spec = template.unwrap_or_else(|| mandate.canonical_slug().to_owned());
            let parsed_tpl = resolve_template(&tpl_spec)?;
            validate_template_matches_desk(mandate, &parsed_tpl, "--template")?;
            let _ = build_benchmark_risk_policy(&parsed_tpl)?;
            let token = match token_env {
                Some(ref var) => {
                    let raw = read_env_secret("--token-env", var, "MCP bearer token")?;
                    validate_bearer_token(&raw)?
                }
                None => format!("mcp-{}", Uuid::new_v4().simple()),
            };
            let pack = Arc::new(DatasetPack::load(&dataset)?);
            let mcp = Arc::new(
                ControlledMcpServer::new(
                    Arc::clone(&pack),
                    mandate,
                    parsed_tpl,
                    format!("serve_mcp_{}", mandate.canonical_slug()),
                    as_of_date,
                )?
                .with_max_trace_entries(DEFAULT_HTTP_MAX_TRACE_ENTRIES),
            );
            let tools: Vec<String> = mcp
                .tools_list()
                .iter()
                .filter_map(|t| {
                    t.get("name")
                        .and_then(serde_json::Value::as_str)
                        .map(ToOwned::to_owned)
                })
                .collect();
            let handle = start_loopback_http_server(Arc::clone(&mcp), bind, port, token).await?;

            let info = json!({
                "status": "listening",
                "bind_addr": handle.bind_addr.to_string(),
                "mcp_url": handle.mcp_url,
                "dataset_id": pack.manifest.dataset_id,
                "dataset_manifest_sha256": pack.dataset_manifest_sha256,
                "mandate": mandate.canonical_slug(),
                "as_of_session": as_of_date.to_string(),
                "auth_required": true,
                "token_source": if token_env.is_some() { "env" } else { "ephemeral_internal" },
                "permitted_tools": tools,
                "note": loopback_policy_note(),
            });
            if as_json {
                println!("{}", serde_json::to_string_pretty(&info)?);
            } else {
                println!(
                    "Controlled Historical MCP listening on {} (mandate={}, as_of={}, dataset_sha256={}, tools={})",
                    handle.mcp_url,
                    mandate.canonical_slug(),
                    as_of_date,
                    pack.dataset_manifest_sha256,
                    tools.len()
                );
            }
            tokio::signal::ctrl_c()
                .await
                .context("waiting for Ctrl-C shutdown signal")?;
            handle.shutdown().await;
        }
        Command::RunArm {
            dataset,
            desk,
            template,
            out_dir,
            model,
            openai_base_url,
            api_key_env,
            temperature,
            seed,
            trials,
            max_tool_rounds,
            timeout_secs,
            starting_cash,
            baseline_file,
            json: as_json,
        } => {
            validate_trials(trials)?;
            validate_starting_cash(starting_cash)?;
            validate_ai_client_params(&model, Some(temperature), max_tool_rounds, timeout_secs)?;
            validate_fresh_private_output_dir(&out_dir)?;
            let mandate = parse_desk(&desk)?;
            let tpl_spec = template.unwrap_or_else(|| mandate.canonical_slug().to_owned());
            let parsed_tpl = resolve_template(&tpl_spec)?;
            validate_template_matches_desk(mandate, &parsed_tpl, "--template")?;
            let _ = build_benchmark_risk_policy(&parsed_tpl)?;
            let baseline_binding = baseline_file
                .as_deref()
                .map(|p| verify_baseline_binding(p, mandate, &parsed_tpl))
                .transpose()?;
            let api_key = read_env_secret("--api-key-env", &api_key_env, "AI API key")?;
            let ai_cfg = AiClientConfig {
                base_url: openai_base_url,
                model,
                api_key,
                temperature: Some(temperature),
                seed,
                max_tool_rounds,
                timeout_secs,
            };
            let (client, endpoint) = build_hardened_openai_client(&ai_cfg).await?;
            let pack = Arc::new(DatasetPack::load(&dataset)?);

            let mut results = Vec::with_capacity(trials);
            for t in 1..=trials {
                let mut trial_cfg = ai_cfg.clone();
                if let Some(s) = seed {
                    trial_cfg.seed = Some(s.wrapping_add((t - 1) as u64));
                }
                let tr = run_arm_trial(
                    &client,
                    &endpoint,
                    &trial_cfg,
                    Arc::clone(&pack),
                    mandate,
                    &parsed_tpl,
                    starting_cash,
                    t,
                )
                .await?;
                results.push(tr);
            }
            let summary = write_arm_run_artifacts(&out_dir, &pack, &results, baseline_binding)?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!(
                    "Controlled MCP Arm Complete: desk={} trials={} net_1x_mean={:+.2}% net_2x_mean={:+.2}% excess_1x_mean={:+.2}pp match_rate={:.2} out_dir={} [approval={}]",
                    summary.arm.mandate.canonical_slug(),
                    summary.arm.trials_completed,
                    summary.arm.net_1x_return_pct.mean,
                    summary.arm.net_2x_return_pct.mean,
                    summary.arm.net_1x_excess_vs_spy_pp.mean,
                    summary.arm.decision_trace_exact_match_rate,
                    out_dir.display(),
                    summary.approval
                );
            }
        }
        Command::RunPaired {
            dataset,
            desk,
            before_template,
            after_template,
            out_dir,
            model,
            openai_base_url,
            api_key_env,
            temperature,
            seed,
            trials,
            max_tool_rounds,
            timeout_secs,
            starting_cash,
            baseline_file,
            before_source,
            after_source,
            attempted_variants,
            run_id,
            verifier_id,
            workspace_id,
            json: as_json,
        } => {
            validate_trials(trials)?;
            validate_starting_cash(starting_cash)?;
            validate_ai_client_params(&model, Some(temperature), max_tool_rounds, timeout_secs)?;
            validate_fresh_private_output_dir(&out_dir)?;
            let mandate = parse_desk(&desk)?;
            let before_spec =
                before_template.unwrap_or_else(|| mandate.canonical_slug().to_owned());
            let before_tpl = resolve_template(&before_spec)?;
            let after_tpl = resolve_template(&after_template)?;
            validate_template_matches_desk(mandate, &before_tpl, "--before-template")?;
            validate_template_matches_desk(mandate, &after_tpl, "--after-template")?;
            let _ = build_benchmark_risk_policy(&before_tpl)?;
            let _ = build_benchmark_risk_policy(&after_tpl)?;
            let baseline_binding = baseline_file
                .as_deref()
                .map(|p| verify_baseline_binding(p, mandate, &before_tpl))
                .transpose()?;

            let provenance = match (before_source, after_source) {
                (Some(bs), Some(asrc)) => {
                    let Some(ref bb) = baseline_binding else {
                        bail!(
                            "--before-source and --after-source require --baseline-file so --before-source is bound to a frozen incumbent baseline; arbitrary unverified --before-source strings on the same checkout are rejected"
                        );
                    };
                    ensure!(
                        bs == bb.incumbent_strategy_fingerprint,
                        "--before-source (`{bs}`) does not match frozen baseline `{}` incumbent.strategy_fingerprint (`{}`)",
                        bb.baseline_id,
                        bb.incumbent_strategy_fingerprint
                    );
                    let anchor_dir = match repo_root_override {
                        Some(p) => p.to_path_buf(),
                        None => std::env::current_dir()
                            .context("failed resolving current directory to verify --after-source")?,
                    };
                    let toplevel = fingerprint::git_toplevel(&anchor_dir).with_context(|| {
                        format!(
                            "cannot locate git repository root from `{}` to verify --after-source against the running checkout's strategy fingerprint",
                            anchor_dir.display()
                        )
                    })?;
                    let actual_after = fingerprint::strategy_fingerprint_in(&toplevel, None)
                        .with_context(|| {
                            format!(
                                "cannot compute running checkout strategy fingerprint under `{}` to verify --after-source (matching `trader_evidence fingerprint`); stage or commit all edits and new files in strategy SOURCES (Cargo.toml, Cargo.lock, src, templates, proto, agent_config.example.txtpb) first",
                                toplevel.display()
                            )
                        })?;
                    ensure!(
                        asrc == actual_after,
                        "--after-source (`{asrc}`) does not match the running checkout's computed strategy fingerprint (`{actual_after}`, via `git ls-files --stage` matching `trader_evidence fingerprint`); pass the exact fingerprint of the staged/committed checkout"
                    );
                    let variants = attempted_variants.unwrap_or(1);
                    let baseline_path = baseline_file
                        .as_deref()
                        .context("missing --baseline-file for provenance command")?;
                    let seed_flag = seed.map(|s| format!(" --seed {s}")).unwrap_or_default();
                    // Keep the original evidence intact and let a new run assign its own identity.
                    let rerun_dir =
                        out_dir.with_file_name(format!("rerun-{}", Uuid::new_v4().simple()));
                    let command = format!(
                        "ai_benchmark run-paired --dataset {} --desk {} --before-template {} --after-template {} --model {} --openai-base-url {} --api-key-env {} --temperature {temperature}{seed_flag} --trials {trials} --max-tool-rounds {max_tool_rounds} --timeout-secs {timeout_secs} --starting-cash {starting_cash} --baseline-file {} --before-source {} --after-source {} --attempted-variants {variants} --out-dir {}",
                        shell_quote_arg(&dataset.to_string_lossy()),
                        mandate.canonical_slug(),
                        shell_quote_arg(&before_spec),
                        shell_quote_arg(&after_template),
                        shell_quote_arg(&model),
                        shell_quote_arg(&openai_base_url),
                        shell_quote_arg(&api_key_env),
                        shell_quote_arg(&baseline_path.to_string_lossy()),
                        shell_quote_arg(&bs),
                        shell_quote_arg(&asrc),
                        shell_quote_arg(&rerun_dir.to_string_lossy()),
                    );
                    let meta = PairedProvenanceMeta {
                        before_source: bs,
                        after_source: asrc,
                        attempted_variants: variants,
                        run_id: run_id
                            .unwrap_or_else(|| format!("run-{}", Uuid::new_v4().simple())),
                        verifier_id: verifier_id.unwrap_or_else(|| "verifier-1".to_owned()),
                        workspace_id: workspace_id.unwrap_or_else(|| "workspace-1".to_owned()),
                        toolchain: format!("quantvibe-agent/{}", env!("CARGO_PKG_VERSION")),
                        command,
                    };
                    meta.validate()?;
                    Some(meta)
                }
                (None, None) => {
                    ensure!(
                        run_id.is_none()
                            && verifier_id.is_none()
                            && workspace_id.is_none()
                            && attempted_variants.is_none(),
                        "--run-id, --verifier-id, --workspace-id, and --attempted-variants require both --before-source and --after-source"
                    );
                    None
                }
                _ => {
                    bail!("specify both --before-source and --after-source together, or omit both")
                }
            };

            let api_key = read_env_secret("--api-key-env", &api_key_env, "AI API key")?;
            let ai_cfg = AiClientConfig {
                base_url: openai_base_url,
                model,
                api_key,
                temperature: Some(temperature),
                seed,
                max_tool_rounds,
                timeout_secs,
            };
            let (client, endpoint) = build_hardened_openai_client(&ai_cfg).await?;
            let pack = Arc::new(DatasetPack::load(&dataset)?);

            let mut before_results = Vec::with_capacity(trials);
            let mut after_results = Vec::with_capacity(trials);
            for t in 1..=trials {
                let mut trial_cfg = ai_cfg.clone();
                if let Some(s) = seed {
                    trial_cfg.seed = Some(s.wrapping_add((t - 1) as u64));
                }
                let b_tr = run_arm_trial(
                    &client,
                    &endpoint,
                    &trial_cfg,
                    Arc::clone(&pack),
                    mandate,
                    &before_tpl,
                    starting_cash,
                    t,
                )
                .await?;
                let a_tr = run_arm_trial(
                    &client,
                    &endpoint,
                    &trial_cfg,
                    Arc::clone(&pack),
                    mandate,
                    &after_tpl,
                    starting_cash,
                    t,
                )
                .await?;
                before_results.push(b_tr);
                after_results.push(a_tr);
            }

            let summary = write_paired_run_artifacts(
                &out_dir,
                &pack,
                &before_results,
                &after_results,
                baseline_binding,
                provenance.as_ref(),
            )?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                println!(
                    "Paired Controlled MCP Benchmark Complete: desk={} trials={} before_1x={:+.2}% after_1x={:+.2}% before_2x={:+.2}% after_2x={:+.2}% bundle_emitted={} out_dir={} [approval={}]",
                    mandate.canonical_slug(),
                    trials,
                    summary.before.net_1x_return_pct.mean,
                    summary.after.net_1x_return_pct.mean,
                    summary.before.net_2x_return_pct.mean,
                    summary.after.net_2x_return_pct.mean,
                    summary.trader_evidence_bundle_emitted,
                    out_dir.display(),
                    summary.approval
                );
            }
        }
        Command::ReplayTranscript {
            dataset,
            transcript,
            template,
            json: as_json,
        } => {
            let pack = Arc::new(DatasetPack::load(&dataset)?);
            let raw = read_regular_file(&transcript, MAX_DATASET_FILE_BYTES)
                .with_context(|| format!("failed reading transcript {}", transcript.display()))?;
            let parsed_transcript: ArmTrialTranscript = serde_json::from_slice(&raw)
                .with_context(|| format!("failed parsing transcript {}", transcript.display()))?;
            let tpl_spec = template.unwrap_or_else(|| parsed_transcript.template_slug.clone());
            let parsed_tpl = resolve_template(&tpl_spec)?;
            validate_template_matches_desk(parsed_transcript.mandate, &parsed_tpl, "--template")?;
            let report = replay_arm_transcript(pack, &parsed_transcript, &parsed_tpl)?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let t = &report.benchmark_report.traders[0];
                println!(
                    "Offline Replay VERIFIED: desk={} sessions={} mcp_calls={} net_1x={:+.2}% net_2x={:+.2}% spy={:+.2}% verdict={:?} [approval={}]",
                    report.mandate.canonical_slug(),
                    report.sessions_verified,
                    report.mcp_tool_calls_verified,
                    t.net_compounded_return_pct,
                    t.stress_2x_compounded_return_pct,
                    t.spy_compounded_return_pct,
                    t.verdict,
                    report.approval
                );
            }
        }
    }
    Ok(())
}
