//! Read-only public paper observations, reusable standalone performance verification,
//! and offline intake for registered comparisons.
//! This process has no access to a broker, model, deployment or approval mechanism.
mod baseline;
mod baseline_ops;
#[path = "../shared/fingerprint.rs"]
mod fingerprint;
mod metrics;
mod observations;
mod report;
mod snapshot;
mod studies;

use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use clap::{Parser, ValueEnum};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    env,
    fs::{self, DirBuilder},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    Text,
    Json,
}

#[derive(Parser)]
#[command(
    about = "Verify public AI trader paper performance vs SPY, validate frozen baselines, and inspect registered studies"
)]
struct Options {
    /// Dedicated private folder containing plan.json and registration/ (recurring monitor mode).
    #[arg(long, conflicts_with_all = ["observe_only", "from_snapshot", "verify_baseline", "compare_baseline", "write_baseline", "baseline_id", "incumbent_commit", "strategy_fingerprint", "short_term_ledger_id", "long_term_ledger_id", "repo_root"])]
    state: Option<PathBuf>,
    /// Verify stored report hashes inside --state without contacting the platform.
    #[arg(long, requires = "state", conflicts_with_all = ["observe_only", "from_snapshot", "verify_baseline", "compare_baseline", "write_baseline", "baseline_id", "incumbent_commit", "strategy_fingerprint", "short_term_ledger_id", "long_term_ledger_id", "repo_root", "save_snapshot", "output", "api_base_url", "require_latest_matched", "days", "format", "json"])]
    verify: bool,
    /// Fetch public paper diagnostics vs SPY on demand without requiring --state or plan.json.
    #[arg(long, conflicts_with_all = ["state", "verify", "from_snapshot", "verify_baseline"])]
    observe_only: bool,
    /// Verify offline from a previously saved snapshot directory (verifies inputs.sha256; zero network calls).
    #[arg(long, conflicts_with_all = ["state", "verify", "observe_only", "verify_baseline", "save_snapshot", "api_base_url"])]
    from_snapshot: Option<PathBuf>,
    /// Strictly offline: validate a frozen baseline JSON file (and optionally check repo file alignment).
    #[arg(long, conflicts_with_all = ["state", "verify", "observe_only", "from_snapshot", "save_snapshot", "days", "api_base_url", "require_latest_matched", "compare_baseline", "write_baseline", "baseline_id", "incumbent_commit", "strategy_fingerprint", "short_term_ledger_id", "long_term_ledger_id"])]
    verify_baseline: Option<PathBuf>,
    /// Compare observed standalone performance against a frozen baseline JSON file (descriptive only).
    #[arg(long, conflicts_with_all = ["state", "verify", "verify_baseline"])]
    compare_baseline: Option<PathBuf>,
    /// Atomically write a new immutable baseline JSON file from a snapshot-backed run (refuses overwrite).
    #[arg(long, conflicts_with_all = ["state", "verify", "verify_baseline"], requires_all = ["baseline_id", "incumbent_commit", "strategy_fingerprint", "short_term_ledger_id", "long_term_ledger_id"])]
    write_baseline: Option<PathBuf>,
    /// Baseline identifier for --write-baseline (e.g. baseline-2026-12-23).
    #[arg(long, requires = "write_baseline")]
    baseline_id: Option<String>,
    /// Full git commit SHA for --write-baseline incumbent binding.
    #[arg(long, requires = "write_baseline")]
    incumbent_commit: Option<String>,
    /// 64-hex trader_evidence strategy fingerprint for --write-baseline.
    #[arg(long, requires = "write_baseline")]
    strategy_fingerprint: Option<String>,
    /// Short-term ledger entry ID for --write-baseline (e.g. tactical-008).
    #[arg(long, requires = "write_baseline")]
    short_term_ledger_id: Option<String>,
    /// Long-term ledger entry ID for --write-baseline (e.g. ownership-008).
    #[arg(long, requires = "write_baseline")]
    long_term_ledger_id: Option<String>,
    /// Repository root (defaults to '.' for --write-baseline; optional for --verify-baseline alignment check).
    #[arg(long, conflicts_with_all = ["state", "verify"])]
    repo_root: Option<PathBuf>,
    /// Save raw fetched JSON payloads, capture.json, and sorted inputs.sha256 into a new directory.
    #[arg(long)]
    save_snapshot: Option<PathBuf>,
    /// Calendar-day lookback window (7..=1095, or 0 for all available history up to 1095 days).
    #[arg(long)]
    days: Option<u32>,
    /// Explicit API base URL override (HTTPS public origin; plain HTTP only on literal loopback IPs).
    /// In --observe-only mode, QUANTVIBE_API_BASE_URL from the environment is also read when omitted.
    #[arg(long)]
    api_base_url: Option<String>,
    /// Output format for standalone, --verify-baseline, or --state verification (defaults to text for standalone mode).
    #[arg(long, value_enum, conflicts_with = "json")]
    format: Option<OutputFormat>,
    /// Shorthand for --format json.
    #[arg(long, conflicts_with = "format")]
    json: bool,
    /// Atomically write the rendered report to this file path (refuses symlinks and non-regular files).
    #[arg(long)]
    output: Option<PathBuf>,
    /// Exit nonzero if the most recent completed NY trading session is unmatched (coverage gap).
    #[arg(long)]
    require_latest_matched: bool,
}

impl Options {
    fn resolved_format(&self) -> Option<OutputFormat> {
        if self.json {
            Some(OutputFormat::Json)
        } else {
            self.format
        }
    }

    fn effective_observe_api_base_url(&self) -> Result<Option<String>> {
        if let Some(explicit) = &self.api_base_url {
            return Ok(Some(explicit.clone()));
        }
        match env::var("QUANTVIBE_API_BASE_URL") {
            Ok(val) => {
                if val.trim().is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(val))
                }
            }
            Err(env::VarError::NotPresent) => Ok(None),
            Err(env::VarError::NotUnicode(_)) => {
                bail!("QUANTVIBE_API_BASE_URL contains non-UTF-8 characters")
            }
        }
    }
}

pub(crate) fn sha(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn ensure_private_dir(path: &Path) -> Result<()> {
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(path)
        .with_context(|| format!("failed to create directory {}", path.display()))
}

pub(crate) fn store(path: &Path, data: &[u8], replace: bool) -> Result<()> {
    store_with_mode(path, data, replace, None)
}

pub(crate) fn store_with_mode(
    path: &Path,
    data: &[u8],
    replace: bool,
    unix_mode: Option<u32>,
) -> Result<()> {
    let dir = validate_output_destination(path)?;
    let mut tmp = NamedTempFile::new_in(&dir)?;
    tmp.write_all(data)?;
    #[cfg(unix)]
    if let Some(mode) = unix_mode {
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _ = unix_mode;
    tmp.as_file().sync_all()?;
    if replace {
        tmp.persist(path)?;
    } else {
        tmp.persist_noclobber(path)?;
    }
    fs::File::open(&dir)?.sync_all()?;
    Ok(())
}

fn verify(dir: &Path) -> Result<usize> {
    let mut count = 0;
    let latest = fs::read(dir.parent().context("missing state")?.join("latest.json"))?;
    ensure!(
        fs::read(dir.join(format!("{}.json", sha(&latest))))? == latest,
        "latest report missing from history"
    );
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let bytes = fs::read(&path)?;
        let report: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            report["approval"] == "unproven"
                && path.file_stem().and_then(|s| s.to_str()) == Some(&sha(&bytes)),
            "damaged historical observation"
        );
        count += 1;
    }
    ensure!(count > 0, "no archived observations");
    Ok(count)
}

fn record(root: &Path, report: &Value) -> Result<()> {
    let data = serde_json::to_vec_pretty(report)?;
    let path = root.join("history").join(format!("{}.json", sha(&data)));
    if path.try_exists()? {
        ensure!(fs::read(&path)? == data, "history integrity failure");
    } else {
        store(&path, &data, false)?;
    }
    store(&root.join("latest.json"), &data, true)?;
    Ok(())
}

fn write_or_print(report: &Value, format: OutputFormat, output: Option<&Path>) -> Result<()> {
    let rendered = match format {
        OutputFormat::Text => report::render_text(report),
        OutputFormat::Json => format!("{}\n", serde_json::to_string_pretty(report)?),
    };
    if let Some(path) = output {
        store(path, rendered.as_bytes(), true)?;
    }
    print!("{rendered}");
    Ok(())
}

fn build_standalone_report(obs: Value, verification_mode: &str) -> Value {
    let latest_matched = obs["latest_matched"] == true;
    let state = if latest_matched {
        "observed"
    } else {
        "coverage_gap"
    };
    let timestamp = obs["captured_at_utc"].clone();
    json!({
        "attempted_at": timestamp,
        "finished_at": obs["captured_at_utc"],
        "approval": "unproven",
        "eligible_for_promotion": false,
        "verification_mode": verification_mode,
        "scope": "Public paper account diagnostics only. No causal improvement claim.",
        "required": "Independent reproduction, five reviews and a separately approved release digest.",
        "status": state,
        "observations": obs,
    })
}

async fn run_state_mode(root: &Path, opt: &Options) -> Result<()> {
    // Validate CLI options upfront before acquiring lock or writing history so bad arguments
    // never record fake feed failures into immutable monitor history.
    let history_days =
        snapshot::validate_history_days(opt.days.unwrap_or(observations::DEFAULT_HISTORY_DAYS))?;
    // In --state mode, only accept an explicit --api-base-url flag (never silently hijack the
    // standing monitor from ambient QUANTVIBE_API_BASE_URL).
    if let Some(explicit_url) = opt.api_base_url.as_deref() {
        snapshot::validate_api_base_url(Some(explicit_url))?;
    }
    if let Some(snap_dir) = opt.save_snapshot.as_deref() {
        snapshot::check_snapshot_destination_available(snap_dir)?;
    }

    let _guard = fs::File::open(root)?;
    _guard.try_lock().context("monitor already active")?;
    let history = root.join("history");
    if opt.verify {
        println!("Verified {} snapshots", verify(&history)?);
        return Ok(());
    }
    ensure_private_dir(&history)?;
    let mut report = json!({
        "attempted_at": Utc::now(),
        "approval": "unproven",
        "eligible_for_promotion": false,
        "scope": "Public paper account diagnostics only. No causal improvement claim.",
        "required": "Independent reproduction, five reviews and a separately approved release digest.",
    });
    let mut failed = false;
    match studies::inspect(root) {
        Ok(s) => report["registered_studies"] = s,
        Err(e) => {
            failed = true;
            eprintln!("Study check failed: {e}");
            report["study_error"] = json!("invalid registration or study inputs");
        }
    }
    // Fetch and evaluate observations without mixing local snapshot-save I/O errors into feed_error.
    let mut snapshot_save_err: Option<anyhow::Error> = None;
    let fetched = snapshot::fetch_live(
        &observations::DESKS,
        history_days,
        opt.api_base_url.as_deref(),
    )
    .await;
    match fetched.and_then(|bundle| {
        let obs = observations::evaluate_bundle(&bundle)?;
        Ok((bundle, obs))
    }) {
        Ok((bundle, mut obs)) => {
            if let Some(snap_dir) = opt.save_snapshot.as_deref() {
                match snapshot::save_snapshot(snap_dir, &observations::DESKS, &bundle) {
                    Ok(manifest_sha) => {
                        obs["inputs_manifest_sha256"] = json!(manifest_sha);
                    }
                    Err(e) => {
                        snapshot_save_err = Some(e);
                    }
                }
            }
            report["observations"] = obs;
        }
        Err(e) => {
            failed = true;
            eprintln!("Paper data unavailable: {e}");
            report["feed_error"] = json!("public data missing or invalid");
        }
    }
    report["finished_at"] = json!(Utc::now());
    let state = if failed {
        "failed"
    } else if report["observations"]["latest_matched"] == true {
        "observed"
    } else {
        "coverage_gap"
    };
    report["status"] = json!(state);
    record(root, &report)?;
    if let Some(fmt) = opt.resolved_format() {
        write_or_print(&report, fmt, opt.output.as_deref())?;
    } else {
        if let Some(path) = opt.output.as_deref() {
            let mut data = serde_json::to_vec_pretty(&report)?;
            data.push(b'\n');
            store(path, &data, true)?;
        }
        println!(
            "status={state} approval=unproven as_of={} matched_intervals={}",
            report["observations"]["as_of"], report["observations"]["matched_intervals"]
        );
    }
    if let Some(err) = snapshot_save_err {
        return Err(err.context("failed to persist snapshot after collecting observations"));
    }
    ensure!(!failed, "incomplete monitor run");
    if opt.require_latest_matched {
        ensure!(
            report["observations"]["latest_matched"] == true,
            "latest completed session is unmatched (coverage gap)"
        );
    }
    Ok(())
}

fn validate_output_destination(path: &Path) -> Result<PathBuf> {
    ensure!(
        !path.to_string_lossy().ends_with('/') && path.file_name().is_some(),
        "output path must include a filename: {}",
        path.display()
    );
    let raw_parent = snapshot::parent_dir(path)?;
    let dir = snapshot::ensure_real_dir(raw_parent, "output parent")?;
    match path.symlink_metadata() {
        Ok(meta) => {
            ensure!(
                !meta.file_type().is_symlink() && meta.file_type().is_file(),
                "refusing to write through symlink or non-regular file: {}",
                path.display()
            );
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("stat failed for {}", path.display())),
    }
    Ok(dir)
}

fn canonical_parent_and_name(path: &Path) -> Result<(PathBuf, std::ffi::OsString)> {
    let name = path
        .file_name()
        .with_context(|| format!("path must include a filename: {}", path.display()))?
        .to_os_string();
    let raw_parent = snapshot::parent_dir(path)?;
    let norm_parent = snapshot::normalize_dir_for_lstat(raw_parent);
    let canon_parent = norm_parent
        .canonicalize()
        .with_context(|| format!("directory does not exist: {}", norm_parent.display()))?;
    Ok((canon_parent, name))
}

fn same_destination_path(a: &Path, b: &Path) -> Result<bool> {
    let (pa, na) = canonical_parent_and_name(a)?;
    let (pb, nb) = canonical_parent_and_name(b)?;
    Ok(na == nb && pa == pb)
}

fn ensure_file_not_overlapping_snapshot(
    file_path: &Path,
    file_label: &str,
    snap_dir: &Path,
    snap_label: &str,
    snap_exists: bool,
) -> Result<()> {
    let norm_snap = snapshot::normalize_dir_for_lstat(snap_dir);
    let (file_parent, file_name) = canonical_parent_and_name(file_path)?;
    let file_full = file_parent.join(&file_name);
    if snap_exists {
        if let Ok(canon_snap) = norm_snap.canonicalize() {
            ensure!(
                file_full != canon_snap && !file_parent.starts_with(&canon_snap),
                "{file_label} must not target or write inside {snap_label}: {}",
                file_path.display()
            );
        }
    } else if let Ok((snap_parent, snap_name)) = canonical_parent_and_name(&norm_snap) {
        let snap_full = snap_parent.join(snap_name);
        ensure!(
            file_full != snap_full && !file_parent.starts_with(&snap_full),
            "{file_label} must not collide with {snap_label}: {}",
            file_path.display()
        );
    }
    Ok(())
}

fn run_verify_baseline(path: &Path, opt: &Options) -> Result<()> {
    if let Some(out) = opt.output.as_deref() {
        validate_output_destination(out)?;
        ensure!(
            !same_destination_path(path, out)?,
            "--output must not overwrite --verify-baseline file"
        );
    }
    let summary = baseline::verify_baseline_file(path, opt.repo_root.as_deref())?;
    match opt.resolved_format().unwrap_or(OutputFormat::Text) {
        OutputFormat::Json => {
            let rendered = format!("{}\n", serde_json::to_string_pretty(&summary)?);
            if let Some(out) = opt.output.as_deref() {
                store(out, rendered.as_bytes(), true)?;
            }
            print!("{rendered}");
        }
        OutputFormat::Text => {
            let align_suffix = summary["repo_alignment"]["status"]
                .as_str()
                .map(|s| {
                    let fp_match = match &summary["repo_alignment"]["matches_strategy_fingerprint"]
                    {
                        Value::Bool(b) => b.to_string(),
                        _ => "unavailable".to_owned(),
                    };
                    format!(" repo_alignment={s} matches_strategy_fingerprint={fp_match}")
                })
                .unwrap_or_default();
            let line = format!(
                "baseline_valid id={} sha256={} incumbent_fingerprint={} as_of={} intervals={} approval=unproven eligible_for_promotion=false{align_suffix}\n",
                summary["baseline_id"].as_str().unwrap_or("?"),
                summary["baseline_sha256"].as_str().unwrap_or("?"),
                summary["incumbent_strategy_fingerprint"].as_str().unwrap_or("?"),
                summary["observed_as_of"].as_str().unwrap_or("?"),
                summary["observed_joint_intervals"].as_u64().unwrap_or(0),
            );
            if let Some(out) = opt.output.as_deref() {
                store(out, line.as_bytes(), true)?;
            }
            print!("{line}");
        }
    }
    Ok(())
}

async fn run_standalone(opt: &Options) -> Result<()> {
    ensure!(
        opt.repo_root.is_none() || opt.write_baseline.is_some(),
        "--repo-root is only valid with --verify-baseline or --write-baseline"
    );
    if let Some(out) = opt.output.as_deref() {
        validate_output_destination(out)?;
    }
    if let Some(snap_dir) = opt.from_snapshot.as_deref() {
        if let Some(out) = opt.output.as_deref() {
            ensure_file_not_overlapping_snapshot(
                out,
                "--output",
                snap_dir,
                "--from-snapshot",
                true,
            )?;
        }
    }
    if let Some(snap_dir) = opt.save_snapshot.as_deref() {
        if let Some(out) = opt.output.as_deref() {
            ensure_file_not_overlapping_snapshot(
                out,
                "--output",
                snap_dir,
                "--save-snapshot",
                false,
            )?;
        }
    }

    let loaded_baseline = if let Some(base_path) = opt.compare_baseline.as_deref() {
        if let Some(out) = opt.output.as_deref() {
            ensure!(
                !same_destination_path(base_path, out)?,
                "--output must not overwrite --compare-baseline file"
            );
        }
        Some(baseline::load_baseline(base_path)?)
    } else {
        None
    };

    let write_params = if let Some(dest) = opt.write_baseline.as_deref() {
        ensure!(
            opt.from_snapshot.is_some() || opt.save_snapshot.is_some(),
            "--write-baseline requires --from-snapshot <DIR> or --save-snapshot <DIR> so the baseline binds inputs_manifest_sha256"
        );
        let root = opt.repo_root.as_deref().unwrap_or_else(|| Path::new("."));
        let params = baseline_ops::BaselineBuildParams {
            baseline_id: opt
                .baseline_id
                .as_deref()
                .context("missing --baseline-id")?,
            git_commit: opt
                .incumbent_commit
                .as_deref()
                .context("missing --incumbent-commit")?,
            strategy_fingerprint: opt
                .strategy_fingerprint
                .as_deref()
                .context("missing --strategy-fingerprint")?,
            short_term_ledger_id: opt
                .short_term_ledger_id
                .as_deref()
                .context("missing --short-term-ledger-id")?,
            long_term_ledger_id: opt
                .long_term_ledger_id
                .as_deref()
                .context("missing --long-term-ledger-id")?,
            repo_root: root,
        };
        baseline_ops::validate_build_params(&params, dest)?;
        if let Some(out) = opt.output.as_deref() {
            ensure!(
                !same_destination_path(dest, out)?,
                "--output and --write-baseline must not point to the same path"
            );
        }
        if let Some(snap_dir) = opt.from_snapshot.as_deref() {
            ensure_file_not_overlapping_snapshot(
                dest,
                "--write-baseline",
                snap_dir,
                "--from-snapshot",
                true,
            )?;
        }
        if let Some(snap_dir) = opt.save_snapshot.as_deref() {
            ensure_file_not_overlapping_snapshot(
                dest,
                "--write-baseline",
                snap_dir,
                "--save-snapshot",
                false,
            )?;
        }
        Some((dest, params))
    } else {
        None
    };

    let (obs, mode) = if let Some(dir) = opt.from_snapshot.as_deref() {
        (
            observations::collect_from_snapshot(dir, opt.days)?,
            "offline_snapshot",
        )
    } else {
        let effective_url = opt.effective_observe_api_base_url()?;
        let collect_opts = observations::CollectOptions {
            history_days: opt.days.unwrap_or(observations::DEFAULT_HISTORY_DAYS),
            api_base_url: effective_url.as_deref(),
            save_snapshot_dir: opt.save_snapshot.as_deref(),
        };
        (
            observations::collect_with_options(&collect_opts).await?,
            "live_observe_only",
        )
    };
    let mut report = build_standalone_report(obs, mode);
    if let Some((ref spec, ref base_sha)) = loaded_baseline {
        report["baseline_comparison"] =
            baseline_ops::compare_against_baseline(&report["observations"], spec, base_sha)?;
    }

    let matched = report["observations"]["matched_intervals"]
        .as_u64()
        .unwrap_or(0);
    let latest_matched = report["observations"]["latest_matched"] == true;
    let gates_pass = matched > 0 && (!opt.require_latest_matched || latest_matched);
    // Persist the immutable baseline only when all requested gates pass, so a failed
    // --require-latest-matched or zero-matched run never leaves an orphaned baseline file.
    if let Some((dest, ref params)) = write_params {
        if gates_pass {
            let spec = baseline_ops::build_baseline_from_report(&report, params)?;
            let written_sha = baseline::write_baseline(dest, &spec)?;
            eprintln!(
                "Frozen baseline {} written to {} (sha256={written_sha})",
                spec.baseline_id,
                dest.display()
            );
        }
    }

    let format = opt.resolved_format().unwrap_or(OutputFormat::Text);
    write_or_print(&report, format, opt.output.as_deref())?;
    ensure!(
        matched > 0,
        "no jointly matched trading intervals found in verification window"
    );
    if opt.require_latest_matched {
        ensure!(
            latest_matched,
            "latest completed session is unmatched (coverage gap)"
        );
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let opt = Options::parse();
    if let Some(root) = opt.state.as_deref() {
        run_state_mode(root, &opt).await
    } else if let Some(path) = opt.verify_baseline.as_deref() {
        run_verify_baseline(path, &opt)
    } else if opt.observe_only || opt.from_snapshot.is_some() {
        run_standalone(&opt).await
    } else {
        bail!(
            "specify one mode: --observe-only, --from-snapshot <DIR>, --verify-baseline <FILE>, or --state <DIR>"
        );
    }
}

#[cfg(test)]
mod tests;
