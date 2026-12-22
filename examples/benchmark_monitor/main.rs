//! Read-only public paper observations and offline intake for registered comparisons.
//! This process has no access to a broker, model, deployment or approval mechanism.
mod observations;
mod studies;

use anyhow::{ensure, Context, Result};
use chrono::Utc;
use clap::Parser;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

#[derive(Parser)]
struct Options {
    /// Dedicated private folder containing plan.json and registration/.
    #[arg(long)]
    state: PathBuf,
    /// Verify stored report hashes without contacting the platform.
    #[arg(long)]
    verify: bool,
}

fn sha(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn store(path: &Path, data: &[u8], replace: bool) -> Result<()> {
    let dir = path.parent().context("missing directory")?;
    let mut tmp = NamedTempFile::new_in(dir)?;
    tmp.write_all(data)?;
    tmp.as_file().sync_all()?;
    if replace {
        tmp.persist(path)?;
    } else {
        tmp.persist_noclobber(path)?;
    }
    fs::File::open(dir)?.sync_all()?;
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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let opt = Options::parse();
    let root = &opt.state;
    let _guard = fs::File::open(root)?;
    _guard.try_lock().context("monitor already active")?;
    let history = root.join("history");
    if opt.verify {
        println!("Verified {} snapshots", verify(&history)?);
        return Ok(());
    }
    fs::create_dir_all(&history)?;
    let mut report = json!({"attempted_at":Utc::now(),"approval":"unproven",
        "scope":"Public paper account diagnostics only. No causal improvement claim.",
        "required":"Independent reproduction, five reviews and a separately approved release digest."});
    let mut failed = false;
    match studies::inspect(root) {
        Ok(s) => report["registered_studies"] = s,
        Err(e) => {
            failed = true;
            eprintln!("Study check failed: {e}");
            report["study_error"] = json!("invalid registration or study inputs");
        }
    }
    match observations::collect().await {
        Ok(obs) => report["observations"] = obs,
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
    println!(
        "status={state} approval=unproven as_of={} matched_intervals={}",
        report["observations"]["as_of"], report["observations"]["matched_intervals"]
    );
    ensure!(!failed, "incomplete monitor run");
    Ok(())
}

#[cfg(test)]
mod tests;
