//! Replay receipts are consistency checks, not authentication. Human reviewers
//! must reconcile them with independently generated runs and the frozen sources.
use super::{archive, is_hex, Mandate, ResultRow, Study};
use anyhow::{ensure, Context, Result};
use chrono::Utc;
use quant_agent::benchmark::TraderSession;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Execution {
    mandate: Mandate,
    run_id: String,
    verifier_id: String,
    workspace_id: String,
    toolchain: String,
    command: String,
    before_source: String,
    after_source: String,
    inputs_sha256: String,
    study_sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TraceDay {
    session: TraderSession,
    // Hash the dated, canonical decision and execution record, including HOLD.
    decision_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    mandate: Mandate,
    run: String,
    verifier: String,
    workspace: String,
    execution: String,
    inputs: String,
    study: String,
    before_trace: String,
    after_trace: String,
    result: String,
}

fn sha(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes.as_ref()))
}

fn identity(label: &str) -> Result<String> {
    let clean = label.trim().to_lowercase();
    ensure!(
        !clean.is_empty()
            && clean
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')),
        "use an opaque run, workspace or verifier identifier"
    );
    Ok(sha(clean))
}

fn trace(path: &Path, sessions: &[TraderSession]) -> Result<String> {
    let days: Vec<TraceDay> = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(days.len() == sessions.len(), "incomplete daily trace");
    for (day, expected) in days.iter().zip(sessions) {
        ensure!(
            day.session == *expected && valid_hash(&day.decision_sha256),
            "trace disagrees with paired study at {}",
            expected.date
        );
    }
    Ok(sha(serde_json::to_vec(&days)?))
}

fn valid_hash(hash: &str) -> bool {
    is_hex(hash, 64) && hash.bytes().any(|c| c != b'0')
}

fn create(dir: &Path, inputs: &Path) -> Result<Receipt> {
    let record = fs::read(dir.join("execution.json"))?;
    let run: Execution = serde_json::from_slice(&record)?;
    let bytes = fs::read(dir.join("study.json"))?;
    let study: Study = serde_json::from_slice(&bytes)?;
    let result = study.evaluate(run.mandate, Utc::now().date_naive())?;
    let frozen = archive::verify_inputs(inputs)?;
    ensure!(
        frozen == run.inputs_sha256
            && sha(&bytes) == run.study_sha256
            && run.before_source == study.before_source
            && run.after_source == study.after_source,
        "run record does not bind these inputs, revisions and outputs"
    );
    ensure!(
        !run.command.trim().is_empty() && !run.toolchain.trim().is_empty(),
        "missing reproduction command or toolchain"
    );
    Ok(Receipt {
        mandate: run.mandate,
        run: identity(&run.run_id)?,
        verifier: identity(&run.verifier_id)?,
        workspace: identity(&run.workspace_id)?,
        execution: sha(record),
        inputs: frozen,
        study: sha(bytes),
        before_trace: trace(&dir.join("before.json"), &study.before.traders[0].sessions)?,
        after_trace: trace(&dir.join("after.json"), &study.after.traders[0].sessions)?,
        result: sha(serde_json::to_vec(&result)?),
    })
}

pub(super) fn emit(dir: &Path, inputs: &Path) -> Result<()> {
    let receipt = create(dir, inputs)?;
    println!("{}", serde_json::to_string_pretty(&receipt)?);
    Ok(())
}

/// The public check can recompute the hashes of both paired return series and
/// their scores. It cannot independently attest to who produced the raw traces.
pub(super) fn require_pair(
    path: &Path,
    study: &[u8],
    result: &mut ResultRow,
    approval: &mut Sha256,
) -> Result<()> {
    if !path.try_exists()? {
        result
            .blockers
            .push("Unreplicated: missing independent run receipts".into());
        return Ok(());
    }
    let bytes = fs::read(path)?;
    let [first, second]: [Receipt; 2] =
        serde_json::from_slice(&bytes).context("expected two independent receipts")?;
    let score = sha(serde_json::to_vec(&result)?);
    let study_hash = sha(study);
    for r in [&first, &second] {
        ensure!(
            [
                &r.run,
                &r.verifier,
                &r.workspace,
                &r.execution,
                &r.inputs,
                &r.before_trace,
                &r.after_trace
            ]
            .into_iter()
            .all(|d| valid_hash(d)),
            "invalid replication digest"
        );
        ensure!(
            r.mandate == result.after.mandate && r.study == study_hash && r.result == score,
            "receipt does not match this desk, study or recalculated result"
        );
    }
    ensure!(
        first.run != second.run
            && first.verifier != second.verifier
            && first.workspace != second.workspace
            && first.execution != second.execution,
        "two distinct executions, workspaces and verifiers required"
    );
    ensure!(
        first.inputs == second.inputs
            && first.before_trace == second.before_trace
            && first.after_trace == second.after_trace,
        "input or daily trace drift between runs"
    );
    approval.update(Sha256::digest(bytes));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{calculation, cutoff};
    use serde_json::json;

    fn write(dir: &Path, name: &str, value: &impl Serialize) {
        fs::write(dir.join(name), serde_json::to_vec(value).unwrap()).unwrap();
    }

    #[test]
    fn scoring_one_study_is_not_an_independent_reproduction() {
        // Exact arithmetic vectors, not evidence of realized returns. Exercise
        // real manifest, file I/O, date matching, benchmark and receipt code.
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let desk = Mandate::ShortTerm;
        let study = calculation(desk, 63);
        write(root, "study.json", &study);
        let bytes = fs::read(root.join("study.json")).unwrap();
        let input = include_bytes!("../../docs/historical-screen.json");
        fs::write(root.join("spec.json"), input).unwrap();
        fs::write(
            root.join("inputs.sha256"),
            format!("{}  spec.json\n", sha(input)),
        )
        .unwrap();
        let manifest = archive::verify_inputs(root).unwrap();
        for (name, arm) in [("before.json", &study.before), ("after.json", &study.after)] {
            let trace: Vec<_> = arm.traders[0]
                .sessions
                .iter()
                .map(|s| TraceDay {
                    session: s.clone(),
                    decision_sha256: sha(serde_json::to_vec(s).unwrap()),
                })
                .collect();
            write(root, name, &trace);
        }
        let receipt = |id: &str| {
            write(
                root,
                "execution.json",
                &json!({
                    "mandate":desk,"run_id":format!("run-{id}"),"verifier_id":format!("reviewer-{id}"),
                    "workspace_id":format!("build-{id}"),"toolchain":"test","command":"arithmetic",
                    "before_source":study.before_source,"after_source":study.after_source,"inputs_sha256":manifest,
                    "study_sha256":sha(&bytes)
                }),
            );
            create(root, root).unwrap()
        };
        let a = receipt("a");
        let b = receipt("b");
        let path = root.join("receipts.json");
        let check = || -> Result<_> {
            let mut result = study.evaluate(desk, cutoff())?;
            let mut approval = Sha256::new();
            require_pair(&path, &bytes, &mut result, &mut approval)?;
            Ok((result.blockers, approval.finalize()))
        };
        assert!(!check().unwrap().0.is_empty());
        write(root, "receipts.json", &[&a]);
        assert!(check().is_err());
        write(root, "receipts.json", &[&a, &a]);
        assert!(check().is_err());
        write(root, "receipts.json", &[&a, &b]);
        let (blockers, old) = check().unwrap();
        assert!(blockers.is_empty());
        let c = receipt("c");
        write(root, "receipts.json", &[&a, &c]);
        assert_ne!(old, check().unwrap().1);
        for field in [
            "verifier",
            "workspace",
            "inputs",
            "study",
            "result",
            "before_trace",
            "after_trace",
            "mandate",
        ] {
            let mut doc = json!([a, b]);
            doc[1][field] = match field {
                "mandate" => json!(Mandate::LongTerm),
                "workspace" | "verifier" => doc[0][field].clone(),
                _ => json!(sha("changed")),
            };
            write(root, "receipts.json", &doc);
            assert!(check().is_err(), "{field}");
        }
        fs::copy(root.join("before.json"), root.join("after.json")).unwrap();
        assert!(create(root, root).is_err());
    }
}
