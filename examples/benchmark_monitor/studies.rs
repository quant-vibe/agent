//! Keep observed returns outside the registered studies. Compare completed inputs only.
use super::{
    observations::{sessions, DESKS},
    sha,
};
use anyhow::{ensure, Context, Result};
use chrono::{Duration, NaiveDate, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs, path::Path, process::Command};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    manifest_sha256: String,
    comparator_sha256: String,
    registered: NaiveDate,
    start: NaiveDate,
    ends: [NaiveDate; 2],
    trials: u32,
}

fn sealed(dir: &Path, expected: &str) -> Result<String> {
    let manifest = fs::read_to_string(dir.join("SHA256SUMS"))?;
    ensure!(
        sha(manifest.as_bytes()) == expected,
        "registration manifest changed"
    );
    let mut revisions = None;
    let mut protocol = None;
    for line in manifest.lines() {
        let (hash, name) = line
            .split_once("  ")
            .context("invalid registration entry")?;
        ensure!(
            !name.contains('/') && !name.contains('\\') && !name.is_empty(),
            "invalid registration name"
        );
        let path = dir.join(name);
        ensure!(
            path.symlink_metadata()?.is_file(),
            "invalid registration file"
        );
        let data = fs::read(path)?;
        ensure!(sha(&data) == hash, "registration bytes changed");
        match name {
            "revisions.txt" => revisions = Some(String::from_utf8(data)?),
            "protocol.md" => protocol = Some(String::from_utf8(data)?),
            _ => {}
        }
    }
    let protocol = protocol.context("missing protocol")?;
    let revisions = revisions.context("missing revisions")?;
    let mut result = Vec::new();
    for (line, arm) in revisions.lines().zip(["control", "candidate"]) {
        let cols: Vec<_> = line.split_whitespace().collect();
        ensure!(
            cols.len() == 3 && cols[0] == arm && cols[2].len() == 64 && protocol.contains(cols[2]),
            "invalid source binding"
        );
        result.push(cols[2]);
    }
    ensure!(
        result.len() == 2 && result[0] != result[1],
        "need both strategy versions"
    );
    Ok(result.join(" "))
}

fn check_study(study: &Value, dates: &[NaiveDate], plan: &Plan, sources: &[&str]) -> Result<()> {
    ensure!(
        study["before_source"] == sources[0] && study["after_source"] == sources[1],
        "strategy revision mismatch"
    );
    ensure!(
        study["attempted_variants"]
            .as_u64()
            .is_some_and(|n| n >= u64::from(plan.trials)),
        "understated attempts"
    );
    for arm in ["before", "after"] {
        ensure!(
            study[arm]["predeclared_at"] == plan.registered.to_string(),
            "registration date mismatch"
        );
        let spy = study[arm]["spy_sessions"]
            .as_array()
            .context("missing SPY sessions")?;
        ensure!(
            spy.len() == dates.len()
                && spy
                    .iter()
                    .zip(dates)
                    .all(|(s, date)| s["date"] == date.to_string()),
            "missing or shifted exchange session"
        );
    }
    Ok(())
}

// This records when a digest was observed locally. An independent verifier must
// check the actual timestamp, authorship and contents of the private manifest.
fn custody(inbox: &Path, pin: &Path, today: NaiveDate, cutoff: NaiveDate) -> Result<Value> {
    let source = inbox.join("custody.sha256");
    if !source.try_exists()? {
        ensure!(!pin.try_exists()?, "custody digest removed");
        return Ok(json!({"status":if today<cutoff {"missing"} else {"deadline_missed"}}));
    }
    let meta = source.symlink_metadata()?;
    ensure!(meta.is_file() && meta.len() <= 66, "invalid custody file");
    let data = fs::read_to_string(source)?;
    let hash = data.trim();
    ensure!(
        hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid custody hash"
    );
    if !pin.try_exists()? {
        if today >= cutoff {
            return Ok(json!({"status":"deadline_missed"}));
        }
        super::store(pin, hash.as_bytes(), false)?;
    }
    ensure!(fs::read(pin)? == hash.as_bytes(), "custody digest changed");
    Ok(json!({"status":"received_unverified","sha256":hash}))
}

fn assessment(trials: &[Value], n: u32) -> &'static str {
    let unique = trials
        .iter()
        .filter_map(|t| t["input_sha256"].as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    if trials.len() != n as usize || unique != n as usize {
        "incomplete_or_duplicate"
    } else if trials.iter().all(|t| t["diagnostic_pass"] == true) {
        "requires_verification"
    } else {
        "failed"
    }
}

fn pin_trial(path: &Path, bytes: &[u8]) -> Result<()> {
    let digest = sha(bytes);
    let pin = path.with_extension("pin");
    if !pin.try_exists()? {
        super::store(&pin, digest.as_bytes(), false)?;
    }
    ensure!(fs::read(&pin)? == digest.as_bytes(), "trial replaced");
    Ok(())
}
fn evaluate(
    path: &Path,
    executable: &Path,
    desk: &str,
    dates: &[NaiveDate],
    plan: &Plan,
    sources: &[&str],
) -> Result<Value> {
    let meta = path.symlink_metadata()?;
    ensure!(
        meta.is_file() && meta.len() <= 16 * 1024 * 1024,
        "invalid study input"
    );
    let bytes = fs::read(path)?;
    pin_trial(path, &bytes)?;
    check_study(&serde_json::from_slice(&bytes)?, dates, plan, sources)?;
    // Use immutable bytes for both the input hash and the official offline comparison.
    let tmp = tempfile::tempdir()?;
    let copy = tmp.path().join("study.json");
    fs::write(&copy, &bytes)?;
    let out = Command::new(executable)
        .env_clear()
        .args(["compare", "--trader", &format!("system-{desk}"), "--input"])
        .arg(&copy)
        .output()?;
    let score: Value = serde_json::from_slice(&out.stdout).context("comparison rejected")?;
    ensure!(
        score["blockers"].is_array()
            && score["comparisons"]
                .as_array()
                .is_some_and(|v| v.len() == 4),
        "invalid comparison"
    );
    Ok(
        json!({"status":"compared","input_sha256":sha(&bytes),"attribution":score["attribution"],"diagnostic_pass":out.status.success(),
        "comparisons":score["comparisons"],"threshold":score["critical_p"],"blockers":score["blockers"],
        "before":score["before"],"after":score["after"]}),
    )
}

pub(super) fn inspect(root: &Path) -> Result<Value> {
    let bytes = fs::read(root.join("plan.json"))?;
    let plan: Plan = serde_json::from_slice(&bytes)?;
    ensure!(
        (3..=100).contains(&plan.trials)
            && plan.registered < plan.start
            && plan
                .ends
                .iter()
                .all(|d| *d >= plan.start && (*d - plan.start).num_days() <= 3650),
        "invalid registration window"
    );
    let rev = sealed(&root.join("registration"), &plan.manifest_sha256)?;
    let sources: Vec<_> = rev.split_whitespace().collect();
    let executable = std::env::current_exe()?.with_file_name("trader_evidence");
    ensure!(
        sha(&fs::read(&executable)?) == plan.comparator_sha256,
        "comparator changed"
    );
    let today = Utc::now().date_naive();
    let embargo = sessions(
        plan.start - Duration::days(30),
        plan.start - Duration::days(1),
    );
    let cutoff = *embargo.iter().rev().nth(4).context("short embargo")?;
    ensure!(plan.registered < cutoff, "late registration");
    let mut results = json!({"plan_sha256":sha(&bytes),"manifest_sha256":plan.manifest_sha256,
        "embargo_begins":cutoff,"custody":"requires independent attestation",
        "independent_reviews":"unverified","trials_required_per_desk":plan.trials});
    for (desk, end) in DESKS.into_iter().zip(plan.ends) {
        let days = sessions(plan.start, end);
        ensure!(
            days.first() == Some(&plan.start) && days.last() == Some(&end),
            "not an exchange session"
        );
        let mut trials = Vec::new();
        if today > end {
            for i in 1..=plan.trials {
                let file = root
                    .join("inbox")
                    .join(desk)
                    .join(format!("trial-{i}.json"));
                let entry = if !file.try_exists()? {
                    json!({"status":"missing"})
                } else {
                    evaluate(&file, &executable, desk, &days, &plan, &sources)
                        .unwrap_or_else(|_| json!({"status":"invalid"}))
                };
                trials.push(entry);
            }
        }
        let intake = custody(
            &root.join("inbox").join(desk),
            &root.join(format!("{desk}.custody")),
            today,
            cutoff,
        )?;
        let assessment = if intake["status"] == "deadline_missed" {
            "incomplete_registration"
        } else if today <= end {
            "pending"
        } else {
            assessment(&trials, plan.trials)
        };
        let phase = if today < cutoff {
            "awaiting_embargo"
        } else if today < plan.start {
            "embargo"
        } else if today <= end {
            "window_open"
        } else {
            "window_closed"
        };
        results[desk] = json!({"custody":intake,"assessment":assessment,"phase":phase,"start":plan.start,"end":end,"expected":days.len(),
            "elapsed_sessions":days.iter().filter(|d|**d<today).count(),"trials":trials});
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    const LOCK: &[u8] = include_bytes!("../../Cargo.lock");
    const PAPER: &[u8] = include_bytes!("../../docs/evidence/2026-12-21/paper-observations.csv");
    #[test]
    fn custody_digest_cannot_be_backdated_or_swapped() {
        let d = tempfile::tempdir().unwrap();
        let pin = d.path().join("pin");
        let cutoff = "2027-01-04".parse().unwrap();
        let early = cutoff - Duration::days(1);
        let status = |day| custody(d.path(), &pin, day, cutoff);
        assert_eq!(status(early).unwrap()["status"], "missing");
        let path = d.path().join("custody.sha256");
        fs::write(&path, sha(LOCK)).unwrap();
        assert_eq!(status(cutoff).unwrap()["status"], "deadline_missed");
        assert!(!pin.exists());
        assert_eq!(status(early).unwrap()["status"], "received_unverified");
        assert_eq!(status(cutoff).unwrap()["sha256"], sha(LOCK));
        fs::write(&path, sha(PAPER)).unwrap();
        assert!(status(cutoff).is_err());
        fs::remove_file(path).unwrap();
        assert!(status(cutoff).is_err());
    }
    #[test]
    fn duplicate_and_missing_trials_withhold_assessment() {
        let t = json!({"input_sha256":sha(PAPER)});
        assert_eq!(
            assessment(&[t.clone(), t.clone(), t], 3),
            "incomplete_or_duplicate"
        );
        assert_eq!(assessment(&[], 3), "incomplete_or_duplicate");
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("trial-1.json");
        pin_trial(&path, PAPER).unwrap();
        pin_trial(&path, PAPER).unwrap();
        assert!(pin_trial(&path, LOCK).is_err());
    }
    #[test]
    fn registration_requires_both_source_bindings_and_intact_archive() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path();
        let control = sha(LOCK);
        let candidate = sha(PAPER);
        let entries = [
            (
                "revisions.txt",
                format!("control HEAD {control}\ncandidate HEAD {candidate}"),
            ),
            ("protocol.md", format!("{control}\n{candidate}")),
        ];
        let mut manifest = String::new();
        for (name, bytes) in entries {
            fs::write(dir.join(name), &bytes).unwrap();
            manifest.push_str(&format!("{}  {name}\n", sha(bytes.as_bytes())));
        }
        let digest = sha(manifest.as_bytes());
        fs::write(dir.join("SHA256SUMS"), &manifest).unwrap();
        assert_eq!(
            sealed(dir, &digest).unwrap(),
            format!("{control} {candidate}")
        );
        assert!(sealed(dir, &candidate).is_err());
        fs::write(dir.join("protocol.md"), PAPER).unwrap();
        assert!(sealed(dir, &digest).is_err());
    }
}
