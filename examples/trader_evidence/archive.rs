//! CI can verify archived results without access to the private research inputs.
//! A full replay must additionally verify the original source tree and data.
use super::{git, is_hex};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path};
use std::process::Command;

const ROOT: &str = "docs/evidence/2026-12-21";
const MANIFEST: &str = "5c99314f98a4d953fee4e82439ec5fe4656678a23a3be1eea4975dfd680897da";
const SCREEN: &str = "historical-results.json";
const CHALLENGE: &str = "spy-challenge.json";
type Hashes = BTreeMap<String, String>;

fn parse(bytes: &[u8]) -> Result<Hashes> {
    let mut hashes = Hashes::new();
    for line in std::str::from_utf8(bytes)?.lines() {
        let (expected, name) = line.split_once("  ").context("invalid checksum entry")?;
        ensure!(
            is_hex(expected, 64)
                && !name.is_empty()
                && !name.contains('\\')
                && Path::new(name)
                    .components()
                    .all(|p| matches!(p, Component::Normal(_))),
            "invalid digest or archive path"
        );
        ensure!(
            hashes.insert(name.into(), expected.into()).is_none(),
            "duplicate checksum entry"
        );
    }
    ensure!(!hashes.is_empty(), "empty checksum list");
    Ok(hashes)
}

fn check_files(root: &Path, list: &Hashes) -> Result<()> {
    for (name, expected) in list {
        let file = root.join(name);
        ensure!(
            file.symlink_metadata()
                .with_context(|| format!("missing pinned file {name}"))?
                .is_file(),
            "not a regular file: {name}"
        );
        let actual = hex::encode(Sha256::digest(fs::read(file)?));
        ensure!(
            &actual == expected,
            "{name}: SHA-256 mismatch; restore the original file, do not refresh it"
        );
    }
    Ok(())
}

pub(super) fn verify_inputs(root: &Path) -> Result<String> {
    let bytes = fs::read(root.join("inputs.sha256"))?;
    let list = parse(&bytes)?;
    check_files(root, &list)?;
    Ok(hex::encode(Sha256::digest(&bytes)))
}

fn inspect(root: &Path) -> Result<(Hashes, Hashes, Hashes)> {
    let bytes = fs::read(root.join("manifest.sha256"))?;
    ensure!(
        hex::encode(Sha256::digest(&bytes)) == MANIFEST,
        "archive manifest changed"
    );
    let files = parse(&bytes)?;
    check_files(root, &files)?;
    let sources = parse(&fs::read(root.join("source.sha256"))?)?;
    let inputs = parse(&fs::read(root.join("inputs.sha256"))?)?;
    let mut recorded = Hashes::new();
    for name in [SCREEN, CHALLENGE] {
        let doc: Value = serde_json::from_slice(&fs::read(root.join(name))?)?;
        ensure!(
            doc["eligible_for_promotion"] == false
                && doc["spec_sha256"] == sources["docs/historical-screen.json"],
            "incorrect scope or screen specification"
        );
        for (sym, meta) in doc["inputs"].as_object().context("missing provenance")? {
            let file = format!("{sym}.json");
            let hash = meta["sha256"].as_str().context("missing bar hash")?;
            ensure!(
                inputs.get(&file).map(String::as_str) == Some(hash),
                "bar digest mismatch: {sym}"
            );
            recorded.insert(file, hash.into());
        }
        if name == SCREEN {
            for entry in doc["observed_paper"]["quality"]
                .as_array()
                .context("missing paper observations")?
            {
                let id = entry["id"].as_str().context("missing desk")?;
                recorded.insert(
                    format!("{id}-full.json"),
                    entry["export_sha256"]
                        .as_str()
                        .context("missing paper hash")?
                        .into(),
                );
            }
        } else {
            ensure!(
                doc["challenge"]["eligible_for_promotion"] == false
                    && doc["challenge"]["protocol_sha256"]
                        == sources["docs/historical-challenge.json"],
                "incorrect challenge classification or specification"
            );
        }
    }
    ensure!(recorded == inputs, "declared and observed inputs differ");
    Ok((files, sources, inputs))
}

pub(super) fn verify(base: Option<&str>, approval: &mut Sha256) -> Result<()> {
    let (files, _, inputs) = inspect(Path::new(ROOT))?;
    if let Some(oid) = base {
        // Old snapshots cannot be removed or replaced, including failed experiments.
        git(
            &[
                "diff",
                "--quiet",
                "--diff-filter=MDTR",
                oid,
                "--",
                "docs/evidence/",
            ],
            &[],
        )
        .context("historical evidence is append-only")?;
    }
    approval.update(MANIFEST.as_bytes());
    eprintln!(
        "Archive verified: {} derived outputs and {} input fingerprints. Not a raw-data replay.",
        files.len() - 2,
        inputs.len()
    );
    Ok(())
}

fn compare(name: &str, output: &[u8], expected: &str) -> Result<()> {
    let hash = hex::encode(Sha256::digest(output));
    ensure!(
        hash == expected,
        "{name}: output mismatch ({hash}); do not replace the frozen baseline"
    );
    Ok(())
}

pub(super) fn reproduce(input_dir: &Path) -> Result<()> {
    let (outputs, sources, inputs) = inspect(Path::new(ROOT))?;
    check_files(Path::new("."), &sources).context("use the pinned replay checkout")?;
    check_files(input_dir, &inputs)?;
    let input_dir = input_dir.canonicalize()?;
    for pass in 1..=2 {
        for name in [SCREEN, CHALLENGE] {
            let mut cmd = Command::new(env!("CARGO"));
            cmd.args([
                "run",
                "--quiet",
                "--locked",
                "--offline",
                "--example",
                "historical_screen",
                "--",
                "--bars",
            ])
            .arg(&input_dir);
            if name == SCREEN {
                cmd.arg("--paper").arg(&input_dir);
            } else {
                cmd.arg("--challenge");
            }
            let run = cmd
                .output()
                .context("starting isolated historical calculation")?;
            ensure!(
                run.status.success(),
                "{name}: calculation failed: {}",
                String::from_utf8_lossy(&run.stderr)
            );
            compare(name, &run.stdout, &outputs[name])?;
            eprintln!("Pass {pass}: {name} matched {}", outputs[name]);
        }
    }
    check_files(&input_dir, &inputs)?;
    println!("Historical replay matched twice. This is not a new holdout or a promotion approval.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_reports_bind_inputs_sources_and_every_rolling_receipt() {
        let root = Path::new(ROOT);
        let (outputs, _, inputs) = inspect(root).unwrap();
        assert_eq!(inputs.len(), 15);
        assert_eq!(outputs.len(), 8);
        let data = fs::read(root.join(CHALLENGE)).unwrap();
        let csv = fs::read_to_string(root.join("spy-fresh-starts.csv")).unwrap();
        let report: Value = serde_json::from_slice(&data).unwrap();
        let mut lines = csv.lines().skip(1);
        let mut count = 0;
        for control in report["challenge"]["controls"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["id"] == "passive_five")
        {
            for point in control["fresh_start"]["756"]["receipts"]
                .as_array()
                .unwrap()
            {
                let cells: Vec<_> = lines.next().unwrap().split(',').collect();
                assert_eq!(cells.len(), 7);
                assert_eq!(cells[0], point["from"].to_string());
                assert_eq!(cells[1], point["to"].to_string());
                assert_eq!(cells[2], "756");
                assert_eq!(cells[3], control["bps_per_side"].to_string());
                for (cell, key) in cells[4..]
                    .iter()
                    .zip(["portfolio_pct", "spy_pct", "excess_pp"])
                {
                    assert!(
                        (cell.parse::<f64>().unwrap() - point[key].as_f64().unwrap()).abs() < 1e-10
                    );
                }
                count += 1;
            }
        }
        assert_eq!(count, 5244);
        assert!(lines.next().is_none());
        assert!(compare(CHALLENGE, &data[1..], &outputs[CHALLENGE]).is_err());
    }

    #[test]
    fn missing_changed_or_ambiguous_inputs_do_not_pass() {
        let dir = tempfile::tempdir().unwrap();
        let root = Path::new(ROOT);
        let bytes = fs::read(root.join("manifest.sha256")).unwrap();
        let list = parse(&bytes).unwrap();
        assert!(parse(&bytes.repeat(2)).is_err());
        assert!(parse(format!("{MANIFEST}  ../unexpected").as_bytes()).is_err());
        assert!(check_files(dir.path(), &list).is_err());
        let file = "paper-observations.csv";
        let mut single = Hashes::new();
        single.insert(file.into(), list[file].clone());
        fs::copy(root.join(file), dir.path().join(file)).unwrap();
        check_files(dir.path(), &single).unwrap();
        fs::write(dir.path().join(file), &bytes).unwrap();
        assert!(check_files(dir.path(), &single).is_err());
    }
}
