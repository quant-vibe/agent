//! Multi-trial stochastic dispersion statistics, frozen baseline binding verification,
//! and `trader_evidence`-compatible private run artifact persistence (`run.sha256`).

use crate::dataset::DatasetPack;
use crate::execution::ArmTrialTranscript;
use crate::fs_safe::{
    create_private_output_dir, format_sha256_manifest, is_clean_opaque_id, is_non_zero_lower_hex,
    read_regular_file, sha256_hex, write_file_noclobber, MAX_DATASET_FILE_BYTES,
};
use anyhow::{ensure, Context, Result};
use quant_agent::benchmark::{BenchmarkVerdict, TraderBenchmarkReport};
use quant_agent::mandate::Mandate;
use quant_agent::templates::ParsedTemplate;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub const RUN_SUMMARY_SCHEMA_VERSION: &str = "controlled-mcp-run-summary-v1";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricDispersion {
    pub count: usize,
    pub min: f64,
    pub median: f64,
    pub mean: f64,
    pub max: f64,
    pub std_dev: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BaselineBinding {
    pub baseline_id: String,
    pub baseline_file_sha256: String,
    pub incumbent_commit: String,
    pub incumbent_strategy_fingerprint: String,
    pub desk_template_sha256: String,
    pub verified_match: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrialCompactRecord {
    pub trial_index: usize,
    pub transcript_file: String,
    pub transcript_sha256: String,
    pub decision_trace_sha256: String,
    pub mcp_tool_calls: usize,
    pub verdict: BenchmarkVerdict,
    pub net_1x_return_pct: f64,
    pub net_2x_return_pct: f64,
    pub spy_return_pct: f64,
    pub net_1x_excess_vs_spy_pp: f64,
    pub net_2x_excess_vs_spy_pp: f64,
    pub net_max_drawdown_pct: f64,
    pub beats_spy_net_1x: bool,
    pub beats_spy_net_2x_stress: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmDispersionSummary {
    pub mandate: Mandate,
    pub template_slug: String,
    pub template_version: String,
    pub template_sha256: String,
    pub trials_completed: usize,
    pub all_trials_beat_spy_1x: bool,
    pub all_trials_beat_spy_2x: bool,
    pub decision_trace_exact_match_rate: f64,
    pub net_1x_return_pct: MetricDispersion,
    pub net_2x_return_pct: MetricDispersion,
    pub net_1x_excess_vs_spy_pp: MetricDispersion,
    pub net_2x_excess_vs_spy_pp: MetricDispersion,
    pub trials: Vec<TrialCompactRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmRunSummary {
    pub schema_version: String,
    pub run_kind: String,
    pub reproducibility_mode: String,
    pub dataset_id: String,
    pub dataset_manifest_sha256: String,
    pub requested_model: String,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub baseline_binding: Option<BaselineBinding>,
    pub arm: ArmDispersionSummary,
    pub approval: String,
    pub eligible_for_promotion: bool,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PairedRunSummary {
    pub schema_version: String,
    pub run_kind: String,
    pub reproducibility_mode: String,
    pub dataset_id: String,
    pub dataset_manifest_sha256: String,
    pub requested_model: String,
    pub temperature: Option<f64>,
    pub seed: Option<u64>,
    pub baseline_binding: Option<BaselineBinding>,
    pub before: ArmDispersionSummary,
    pub after: ArmDispersionSummary,
    pub trader_evidence_bundle_emitted: bool,
    pub approval: String,
    pub eligible_for_promotion: bool,
    pub caveat: String,
}

#[derive(Debug, Clone)]
pub struct PairedProvenanceMeta {
    pub before_source: String,
    pub after_source: String,
    pub attempted_variants: u32,
    pub run_id: String,
    pub verifier_id: String,
    pub workspace_id: String,
    pub toolchain: String,
    pub command: String,
}

impl PairedProvenanceMeta {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            is_non_zero_lower_hex(&self.before_source, 64)
                && is_non_zero_lower_hex(&self.after_source, 64)
                && self.before_source != self.after_source,
            "before_source and after_source must be distinct non-zero 64-hex SHA-256 strategy fingerprints"
        );
        ensure!(
            self.attempted_variants >= 1,
            "attempted_variants must be >= 1"
        );
        ensure!(
            is_clean_opaque_id(&self.run_id)
                && is_clean_opaque_id(&self.verifier_id)
                && is_clean_opaque_id(&self.workspace_id),
            "run_id, verifier_id, and workspace_id must be clean opaque ASCII identifiers"
        );
        ensure!(
            !self.toolchain.trim().is_empty()
                && !self.command.trim().is_empty()
                && !self.toolchain.chars().any(char::is_control)
                && !self.command.chars().any(char::is_control),
            "toolchain and command must be non-empty without control characters"
        );
        Ok(())
    }
}

pub fn compute_dispersion(values: &[f64]) -> Result<MetricDispersion> {
    ensure!(!values.is_empty(), "dispersion requires at least one value");
    let mut sorted = Vec::with_capacity(values.len());
    for &v in values {
        ensure!(v.is_finite(), "non-finite metric in dispersion calculation");
        sorted.push(v);
    }
    sorted.sort_by(|a, b| a.total_cmp(b));
    let count = sorted.len();
    let min = sorted[0];
    let max = sorted[count - 1];
    let median = if count % 2 == 1 {
        sorted[count / 2]
    } else {
        (sorted[count / 2 - 1] + sorted[count / 2]) / 2.0
    };
    let mean = sorted.iter().sum::<f64>() / count as f64;
    let variance = sorted
        .iter()
        .map(|v| {
            let d = *v - mean;
            d * d
        })
        .sum::<f64>()
        / count as f64;
    let std_dev = variance.sqrt();
    ensure!(
        min.is_finite()
            && median.is_finite()
            && mean.is_finite()
            && max.is_finite()
            && std_dev.is_finite(),
        "dispersion calculation overflowed into non-finite value"
    );
    Ok(MetricDispersion {
        count,
        min,
        median,
        mean,
        max,
        std_dev,
    })
}

/// Verifies a frozen baseline JSON (e.g. `docs/studies/baselines/baseline-2026-12-23.json`)
/// against the incumbent arm's template SHA-256 and desk mandate/slug. Fails closed on mismatch.
pub fn verify_baseline_binding(
    baseline_path: &Path,
    mandate: Mandate,
    incumbent_template: &ParsedTemplate,
) -> Result<BaselineBinding> {
    let raw = read_regular_file(baseline_path, MAX_DATASET_FILE_BYTES)
        .with_context(|| format!("failed reading baseline file {}", baseline_path.display()))?;
    let baseline_file_sha256 = sha256_hex(&raw);
    let doc: Value = serde_json::from_slice(&raw)
        .with_context(|| format!("failed parsing baseline JSON {}", baseline_path.display()))?;

    ensure!(
        doc.get("schema_version").and_then(Value::as_u64) == Some(1),
        "baseline JSON must have schema_version == 1"
    );
    ensure!(
        doc.get("approval").and_then(Value::as_str) == Some("unproven")
            && doc.get("eligible_for_promotion").and_then(Value::as_bool) == Some(false),
        "baseline JSON must declare approval=\"unproven\" and eligible_for_promotion=false"
    );
    let baseline_id = doc
        .get("baseline_id")
        .and_then(Value::as_str)
        .context("baseline JSON missing baseline_id")?
        .to_owned();
    ensure!(
        is_clean_opaque_id(&baseline_id),
        "baseline_id `{baseline_id}` must be a clean opaque ASCII identifier"
    );
    let inc = doc
        .get("incumbent")
        .context("baseline JSON missing incumbent section")?;
    let incumbent_commit = inc
        .get("git_commit")
        .and_then(Value::as_str)
        .context("baseline JSON missing incumbent.git_commit")?
        .to_owned();
    ensure!(
        is_non_zero_lower_hex(&incumbent_commit, 40),
        "baseline incumbent.git_commit `{incumbent_commit}` must be a 40-char lowercase hex SHA"
    );
    let incumbent_strategy_fingerprint = inc
        .get("strategy_fingerprint")
        .and_then(Value::as_str)
        .context("baseline JSON missing incumbent.strategy_fingerprint")?
        .to_owned();
    ensure!(
        is_non_zero_lower_hex(&incumbent_strategy_fingerprint, 64),
        "baseline incumbent.strategy_fingerprint must be a non-zero 64-char lowercase hex SHA-256"
    );
    let desks = inc
        .get("desks")
        .and_then(Value::as_array)
        .context("baseline JSON missing incumbent.desks")?;

    let target_slug = mandate.canonical_slug();
    let expected_mandate_key = match mandate {
        Mandate::ShortTerm => "short_term",
        Mandate::LongTerm => "long_term",
    };
    let desk_entry = desks
        .iter()
        .find(|d| {
            d.get("template_slug")
                .and_then(Value::as_str)
                .is_some_and(|s| s == target_slug)
        })
        .with_context(|| format!("baseline JSON missing desk `{target_slug}`"))?;
    ensure!(
        desk_entry.get("mandate").and_then(Value::as_str) == Some(expected_mandate_key),
        "baseline desk `{target_slug}` mandate does not match expected `{expected_mandate_key}`"
    );
    let expected_tpl_sha = desk_entry
        .get("template_sha256")
        .and_then(Value::as_str)
        .context("baseline desk missing template_sha256")?
        .to_owned();
    ensure!(
        is_non_zero_lower_hex(&expected_tpl_sha, 64),
        "baseline desk template_sha256 must be a non-zero 64-char lowercase hex SHA-256"
    );
    ensure!(
        expected_tpl_sha == incumbent_template.content_sha256,
        "incumbent template SHA-256 (`{}`) does not match frozen baseline `{baseline_id}` (`{expected_tpl_sha}`)",
        incumbent_template.content_sha256
    );

    Ok(BaselineBinding {
        baseline_id,
        baseline_file_sha256,
        incumbent_commit,
        incumbent_strategy_fingerprint,
        desk_template_sha256: expected_tpl_sha,
        verified_match: true,
    })
}

fn validate_arm_trials_before_write(
    dataset: &DatasetPack,
    trials: &[ArmTrialTranscript],
    label: &str,
) -> Result<()> {
    ensure!(
        !trials.is_empty(),
        "{label}: at least one trial is required"
    );
    let first = &trials[0];
    let mut seen_indices = BTreeSet::new();
    for t in trials {
        ensure!(
            t.trial_index >= 1 && seen_indices.insert(t.trial_index),
            "{label}: trial_index must be >= 1 and unique (got {})",
            t.trial_index
        );
        ensure!(
            t.dataset_id == dataset.manifest.dataset_id
                && t.dataset_manifest_sha256 == dataset.dataset_manifest_sha256,
            "{label}: trial {} dataset metadata does not match frozen dataset",
            t.trial_index
        );
        ensure!(
            t.mandate == first.mandate
                && t.template_slug == first.template_slug
                && t.template_version == first.template_version
                && t.template_sha256 == first.template_sha256
                && t.requested_model == first.requested_model,
            "{label}: trial {} metadata disagrees with trial {}",
            t.trial_index,
            first.trial_index
        );
        ensure!(
            t.benchmark_report.traders.len() == 1,
            "{label}: trial {} benchmark_report must contain exactly 1 trader entry",
            t.trial_index
        );
        ensure!(
            t.approval == "unproven" && !t.eligible_for_promotion,
            "{label}: trial {} has invalid promotion metadata",
            t.trial_index
        );
    }
    Ok(())
}

fn summarize_arm_trials(
    trials: &[ArmTrialTranscript],
    file_prefix: &str,
    written_files: &mut BTreeMap<String, String>,
    out_dir: &Path,
) -> Result<ArmDispersionSummary> {
    ensure!(!trials.is_empty(), "at least one trial is required");
    let first = &trials[0];
    let mut records = Vec::with_capacity(trials.len());
    let mut net_1x = Vec::with_capacity(trials.len());
    let mut net_2x = Vec::with_capacity(trials.len());
    let mut ex_1x = Vec::with_capacity(trials.len());
    let mut ex_2x = Vec::with_capacity(trials.len());
    let mut trace_hashes = Vec::with_capacity(trials.len());

    for t in trials {
        let rep: &TraderBenchmarkReport = t
            .benchmark_report
            .traders
            .first()
            .context("trial benchmark_report missing trader entry")?;
        let filename = format!("{file_prefix}-trial-{}.json", t.trial_index);
        let bytes = serde_json::to_vec_pretty(t)?;
        let digest = sha256_hex(&bytes);
        write_file_noclobber(&out_dir.join(&filename), &bytes, 0o600)?;
        written_files.insert(filename.clone(), digest.clone());

        let trace_bytes = serde_json::to_vec(&t.trace_days)?;
        let trace_hash = sha256_hex(&trace_bytes);
        trace_hashes.push(trace_hash.clone());

        let mcp_calls: usize = t.sessions.iter().map(|s| s.inference.mcp_trace.len()).sum();

        net_1x.push(rep.net_compounded_return_pct);
        net_2x.push(rep.stress_2x_compounded_return_pct);
        ex_1x.push(rep.net_excess_pct_pts);
        ex_2x.push(rep.stress_2x_excess_pct_pts);

        records.push(TrialCompactRecord {
            trial_index: t.trial_index,
            transcript_file: filename,
            transcript_sha256: digest,
            decision_trace_sha256: trace_hash,
            mcp_tool_calls: mcp_calls,
            verdict: rep.verdict,
            net_1x_return_pct: rep.net_compounded_return_pct,
            net_2x_return_pct: rep.stress_2x_compounded_return_pct,
            spy_return_pct: rep.spy_compounded_return_pct,
            net_1x_excess_vs_spy_pp: rep.net_excess_pct_pts,
            net_2x_excess_vs_spy_pp: rep.stress_2x_excess_pct_pts,
            net_max_drawdown_pct: rep.net_max_drawdown_pct,
            beats_spy_net_1x: rep.beats_spy_net_1x,
            beats_spy_net_2x_stress: rep.beats_spy_net_2x_stress,
        });
    }

    // Fraction of trials matching the most frequent exact decision trace hash.
    let mut freq: BTreeMap<&str, usize> = BTreeMap::new();
    for h in &trace_hashes {
        *freq.entry(h.as_str()).or_insert(0) += 1;
    }
    let max_agree = freq.values().copied().max().unwrap_or(0);
    let exact_match_rate = max_agree as f64 / trials.len() as f64;

    Ok(ArmDispersionSummary {
        mandate: first.mandate,
        template_slug: first.template_slug.clone(),
        template_version: first.template_version.clone(),
        template_sha256: first.template_sha256.clone(),
        trials_completed: trials.len(),
        all_trials_beat_spy_1x: records.iter().all(|r| r.beats_spy_net_1x),
        all_trials_beat_spy_2x: records.iter().all(|r| r.beats_spy_net_2x_stress),
        decision_trace_exact_match_rate: exact_match_rate,
        net_1x_return_pct: compute_dispersion(&net_1x)?,
        net_2x_return_pct: compute_dispersion(&net_2x)?,
        net_1x_excess_vs_spy_pp: compute_dispersion(&ex_1x)?,
        net_2x_excess_vs_spy_pp: compute_dispersion(&ex_2x)?,
        trials: records,
    })
}

/// Writes private artifacts (`0700` dir, `0600` files, noclobber) for a single-arm run plus `run.sha256`.
pub fn write_arm_run_artifacts(
    out_dir: &Path,
    dataset: &DatasetPack,
    trials: &[ArmTrialTranscript],
    baseline_binding: Option<BaselineBinding>,
) -> Result<ArmRunSummary> {
    validate_arm_trials_before_write(dataset, trials, "arm")?;
    let dir = create_private_output_dir(out_dir)?;
    let mut written = BTreeMap::new();
    let arm = summarize_arm_trials(trials, "transcript", &mut written, &dir)?;

    let first = &trials[0];
    let bench_bytes = serde_json::to_vec_pretty(&first.benchmark_input)?;
    write_file_noclobber(&dir.join("benchmark-input.json"), &bench_bytes, 0o600)?;
    written.insert("benchmark-input.json".to_owned(), sha256_hex(&bench_bytes));

    let trace_bytes = serde_json::to_vec_pretty(&first.trace_days)?;
    write_file_noclobber(&dir.join("trace.json"), &trace_bytes, 0o600)?;
    written.insert("trace.json".to_owned(), sha256_hex(&trace_bytes));

    let summary = ArmRunSummary {
        schema_version: RUN_SUMMARY_SCHEMA_VERSION.to_owned(),
        run_kind: "single_arm_controlled_mcp".to_owned(),
        reproducibility_mode: "fresh_real_ai_inference".to_owned(),
        dataset_id: dataset.manifest.dataset_id.clone(),
        dataset_manifest_sha256: dataset.dataset_manifest_sha256.clone(),
        requested_model: first.requested_model.clone(),
        temperature: first.temperature,
        seed: first.seed,
        baseline_binding,
        arm,
        approval: "unproven".to_owned(),
        eligible_for_promotion: false,
        caveat: "Controlled historical MCP real-AI arm run. Unproven / research only; promotion requires paired OOS evidence, 2x friction hurdles, two independent reproduction receipts, five independent reviews, and external approval."
            .to_owned(),
    };
    let summary_bytes = serde_json::to_vec_pretty(&summary)?;
    write_file_noclobber(&dir.join("summary.json"), &summary_bytes, 0o600)?;
    written.insert("summary.json".to_owned(), sha256_hex(&summary_bytes));

    let manifest_text = format_sha256_manifest(&written);
    write_file_noclobber(&dir.join("run.sha256"), manifest_text.as_bytes(), 0o600)?;

    Ok(summary)
}

/// Writes private artifacts (`0700` dir, `0600` files, noclobber) for a paired before-vs-after run.
/// When `provenance` is provided AND every trial in each arm agrees identically on the decision
/// trace (`decision_trace_exact_match_rate == 1.0`), also emits exact `trader_evidence`-compatible
/// `study.json`, `before.json`, `after.json`, and `execution.json` alongside all multi-trial transcripts.
/// If multi-trial outputs diverge (`exact_match_rate < 1.0`), `trader_evidence_bundle_emitted` stays
/// `false` so Trial-1-only cherry-picking cannot enter the deterministic receipt pipeline.
pub fn write_paired_run_artifacts(
    out_dir: &Path,
    dataset: &DatasetPack,
    before_trials: &[ArmTrialTranscript],
    after_trials: &[ArmTrialTranscript],
    baseline_binding: Option<BaselineBinding>,
    provenance: Option<&PairedProvenanceMeta>,
) -> Result<PairedRunSummary> {
    if let Some(meta) = provenance {
        meta.validate()?;
        if let Some(ref bb) = baseline_binding {
            ensure!(
                meta.before_source == bb.incumbent_strategy_fingerprint,
                "provenance before_source (`{}`) does not match frozen baseline `{}` incumbent_strategy_fingerprint (`{}`)",
                meta.before_source,
                bb.baseline_id,
                bb.incumbent_strategy_fingerprint
            );
        }
    }
    validate_arm_trials_before_write(dataset, before_trials, "before")?;
    validate_arm_trials_before_write(dataset, after_trials, "after")?;
    ensure!(
        before_trials[0].mandate == after_trials[0].mandate,
        "paired arms must share the same mandate"
    );
    ensure!(
        before_trials[0].requested_model == after_trials[0].requested_model,
        "paired arms must share the same requested_model"
    );

    let dir = create_private_output_dir(out_dir)?;
    let mut written = BTreeMap::new();

    let before = summarize_arm_trials(before_trials, "transcript-before", &mut written, &dir)?;
    let after = summarize_arm_trials(after_trials, "transcript-after", &mut written, &dir)?;

    let b0 = &before_trials[0];
    let a0 = &after_trials[0];

    let deterministic_agreement = (before.decision_trace_exact_match_rate - 1.0).abs() <= 1e-12
        && (after.decision_trace_exact_match_rate - 1.0).abs() <= 1e-12;

    let mut bundle_emitted = false;
    if let Some(meta) = provenance {
        if deterministic_agreement {
            let before_trace_bytes = serde_json::to_vec_pretty(&b0.trace_days)?;
            write_file_noclobber(&dir.join("before.json"), &before_trace_bytes, 0o600)?;
            written.insert("before.json".to_owned(), sha256_hex(&before_trace_bytes));

            let after_trace_bytes = serde_json::to_vec_pretty(&a0.trace_days)?;
            write_file_noclobber(&dir.join("after.json"), &after_trace_bytes, 0o600)?;
            written.insert("after.json".to_owned(), sha256_hex(&after_trace_bytes));

            let first_session = dataset.session_dates[0].to_string();
            let last_session = dataset.session_dates[dataset.session_dates.len() - 1].to_string();
            let study_doc = json!({
                "before_source": meta.before_source,
                "after_source": meta.after_source,
                "registration_ref": dataset.manifest.registration_ref,
                "cost_model_ref": dataset.manifest.cost_model_ref,
                "first_session": first_session,
                "last_session": last_session,
                "attempted_variants": meta.attempted_variants,
                "news": [],
                "vetoes": [],
                "before": b0.benchmark_input,
                "after": a0.benchmark_input,
            });
            let study_bytes = serde_json::to_vec_pretty(&study_doc)?;
            let study_sha256 = sha256_hex(&study_bytes);
            write_file_noclobber(&dir.join("study.json"), &study_bytes, 0o600)?;
            written.insert("study.json".to_owned(), study_sha256.clone());

            let exec_doc = json!({
                "mandate": a0.mandate,
                "run_id": meta.run_id,
                "verifier_id": meta.verifier_id,
                "workspace_id": meta.workspace_id,
                "toolchain": meta.toolchain,
                "command": meta.command,
                "before_source": meta.before_source,
                "after_source": meta.after_source,
                "inputs_sha256": dataset.dataset_manifest_sha256,
                "study_sha256": study_sha256,
            });
            let exec_bytes = serde_json::to_vec_pretty(&exec_doc)?;
            write_file_noclobber(&dir.join("execution.json"), &exec_bytes, 0o600)?;
            written.insert("execution.json".to_owned(), sha256_hex(&exec_bytes));
            bundle_emitted = true;
        }
    }

    let caveat = if provenance.is_some() && !deterministic_agreement {
        "Paired controlled historical MCP real-AI benchmark run. Multi-trial outputs diverged across repeated fresh inference calls (decision_trace_exact_match_rate < 1.0); per the stochastic reproducibility contract, trader_evidence study.json/execution.json were withheld (research-only, zero cherry-picking). All trials are retained; stays Unproven / research only."
            .to_owned()
    } else {
        "Paired controlled historical MCP real-AI benchmark run. All trials are retained without cherry-picking; stays Unproven / research only until full OOS hurdles, independent reproduction receipts, five independent reviews, and external approval."
            .to_owned()
    };

    let summary = PairedRunSummary {
        schema_version: RUN_SUMMARY_SCHEMA_VERSION.to_owned(),
        run_kind: "paired_controlled_mcp".to_owned(),
        reproducibility_mode: "fresh_real_ai_inference".to_owned(),
        dataset_id: dataset.manifest.dataset_id.clone(),
        dataset_manifest_sha256: dataset.dataset_manifest_sha256.clone(),
        requested_model: a0.requested_model.clone(),
        temperature: a0.temperature,
        seed: a0.seed,
        baseline_binding,
        before,
        after,
        trader_evidence_bundle_emitted: bundle_emitted,
        approval: "unproven".to_owned(),
        eligible_for_promotion: false,
        caveat,
    };
    let summary_bytes = serde_json::to_vec_pretty(&summary)?;
    write_file_noclobber(&dir.join("summary.json"), &summary_bytes, 0o600)?;
    written.insert("summary.json".to_owned(), sha256_hex(&summary_bytes));

    let manifest_text = format_sha256_manifest(&written);
    write_file_noclobber(&dir.join("run.sha256"), manifest_text.as_bytes(), 0o600)?;

    Ok(summary)
}
