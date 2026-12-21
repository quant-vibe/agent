//! Repository research tool, deliberately not part of the trading binary.
mod archive;
mod attribution;
mod paired;
mod replication;
#[path = "../shared/sign.rs"]
mod sign;
#[cfg(test)]
mod tests;

use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use clap::{Parser, Subcommand};
use paired::{ResultRow, Study};
use quant_agent::mandate::Mandate;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

const REGISTRY: &str = "docs/studies/ledger.json";
const BEGIN: &str = "<!-- trader-studies:begin -->";
const END: &str = "<!-- trader-studies:end -->";
const SOURCES: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "src",
    "templates",
    "proto",
    "agent_config.example.txtpb",
];
const DESKS: [Mandate; 2] = [Mandate::ShortTerm, Mandate::LongTerm];

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Print the strategy fingerprint of the index (or a full commit ID).
    Fingerprint {
        #[arg(long)]
        base: Option<String>,
    },
    /// Print the canonical README fragment without editing anything.
    Render,
    /// Verify the ledger and execute each current regression by exact name.
    Check {
        #[arg(long)]
        base: Option<String>,
    },
    /// Print a paired comparison for one local input. Nonzero unless all hurdles pass.
    Compare {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        trader: String,
    },
    /// Recompute both archived historical screens twice using the private frozen inputs.
    Reproduce {
        #[arg(long)]
        inputs: PathBuf,
    },
    /// Output a redacted receipt for one independently regenerated, paired strategy run.
    Receipt {
        #[arg(long)]
        run_dir: PathBuf,
        #[arg(long)]
        inputs: PathBuf,
    },
    /// Require both passing studies and independent approval of this evidence bundle.
    Release,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Row {
    id: String,
    mandate: Mandate,
    before_source: String,
    after_source: String,
    theory: String,
    algorithm: String,
    before: String,
    after: String,
    news_to_rule: String,
    trap_and_tradeoff: String,
    regression: String,
}

fn git(args: &[&str], paths: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("git").args(args).args(paths).output()?;
    ensure!(
        out.status.success(),
        "cannot establish clean tracked source or revision: {}",
        args[0]
    );
    Ok(out.stdout)
}

fn is_hex(s: &str, n: usize) -> bool {
    s.len() == n
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

// A new documentation commit must not invalidate its own record. Use the same
// ordered mode, object ID and NUL-terminated path representation for either tree.
fn fingerprint(base: Option<&str>) -> Result<String> {
    let bytes = match base {
        Some(oid) => {
            ensure!(
                is_hex(oid, 40) || is_hex(oid, 64),
                "base must be a full commit ID"
            );
            git(
                &[
                    "ls-tree",
                    "-rz",
                    "--full-tree",
                    "--format=%(objectmode) %(objectname) 0%x09%(path)",
                    oid,
                    "--",
                ],
                SOURCES,
            )?
        }
        None => {
            git(&["diff", "--quiet", "--"], SOURCES)?;
            ensure!(
                git(
                    &["ls-files", "--others", "--exclude-standard", "-z", "--"],
                    SOURCES
                )?
                .is_empty(),
                "stage new strategy files first"
            );
            git(&["ls-files", "--stage", "-z", "--"], SOURCES)?
        }
    };
    ensure!(!bytes.is_empty(), "empty strategy tree");
    Ok(hex::encode(Sha256::digest(bytes)))
}

fn validate_text(s: &str) -> Result<()> {
    ensure!(
        !s.trim().is_empty() && !s.contains(['|', '<', '>']) && !s.chars().any(char::is_control),
        "empty or unsafe table field"
    );
    Ok(())
}

impl Row {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.id.is_empty()
                && self
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid study ID"
        );
        ensure!(
            is_hex(&self.before_source, 64)
                && is_hex(&self.after_source, 64)
                && self.before_source != self.after_source,
            "invalid or identical strategy identifiers"
        );
        ensure!(
            !self.regression.is_empty()
                && self
                    .regression
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b':'),
            "invalid test name"
        );
        for value in [
            &self.theory,
            &self.algorithm,
            &self.before,
            &self.after,
            &self.news_to_rule,
            &self.trap_and_tradeoff,
        ] {
            validate_text(value)?;
        }
        Ok(())
    }

    fn regression_check(&self) -> Result<()> {
        let out = Command::new(env!("CARGO"))
            .args([
                "test",
                "--locked",
                "--lib",
                "--",
                "--exact",
                &self.regression,
            ])
            .output()?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        ensure!(
            out.status.success()
                && stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
            "{}: regression missing, ignored or failed: {}",
            self.id,
            self.regression
        );
        eprintln!("{}: passed {}", self.id, self.regression);
        Ok(())
    }

    fn evaluate(&self, bundle: &mut Sha256) -> Result<Option<ResultRow>> {
        let path = Path::new("docs/studies").join(format!("{}.json", self.id));
        let replication = Path::new("docs/studies/reproductions").join(format!("{}.json", self.id));
        if !path.try_exists()? {
            ensure!(
                !replication.try_exists()?,
                "{}: receipts without a study",
                self.id
            );
            return Ok(None);
        }
        let bytes = fs::read(&path)?;
        bundle.update(Sha256::digest(self.id.as_bytes()));
        bundle.update(Sha256::digest(&bytes));
        let study: Study =
            serde_json::from_slice(&bytes).with_context(|| format!("invalid study {}", self.id))?;
        ensure!(
            study.before_source == self.before_source && study.after_source == self.after_source,
            "{}: study belongs to another strategy",
            self.id
        );
        let mut result = study.evaluate(self.mandate, Utc::now().date_naive())?;
        replication::require_pair(&replication, &bytes, &mut result, bundle)?;
        Ok(Some(result))
    }

    fn markdown(&self, result: Option<&ResultRow>) -> String {
        let history = match result {
            None => "**Unproven** · gain not measured".into(),
            Some(r) => {
                let status = if r.blockers.is_empty() {
                    "Conditional pass"
                } else {
                    "Not qualified"
                };
                let largest_p = r
                    .comparisons
                    .iter()
                    .map(|x| x.one_sided_p)
                    .fold(0.0_f64, f64::max);
                format!(
                    concat!(
                        "[{}](docs/studies/{}.json) · {} to {}, n={} · net {:+.3}% → {:+.3}%",
                        " · Δ {:+.3} pp · vs SPY {:+.3} pp · 2× Δ {:+.3} pp · 2× vs SPY {:+.3} pp",
                        " · drawdown {:.2}% → {:.2}% · largest p {:.3e}, cutoff {:.3e}"
                    ),
                    status,
                    self.id,
                    r.after.start_date,
                    r.after.end_date,
                    r.after.sample_count,
                    r.before.net_compounded_return_pct,
                    r.after.net_compounded_return_pct,
                    r.comparisons[0].lift_percentage_points,
                    r.after.net_excess_pct_pts,
                    r.comparisons[2].lift_percentage_points,
                    r.after.stress_2x_excess_pct_pts,
                    r.before.net_max_drawdown_pct,
                    r.after.net_max_drawdown_pct,
                    largest_p,
                    r.critical_p
                )
            }
        };
        let (news, traps) = match result {
            None => (
                self.news_to_rule.clone(),
                format!(
                    "{} Losses avoided and gains missed: unknown.",
                    self.trap_and_tradeoff
                ),
            ),
            Some(r) => {
                let a = &r.attribution;
                (format!("{} · {} reported events", self.news_to_rule, a.news_observations),
                 format!("{} · {} reported vetoes: avoided {:.2} bp, missed {:.2} bp (diagnostic only)",
                         self.trap_and_tradeoff, a.veto_count, a.avoided_losses_bp, a.missed_gains_bp))
            }
        };
        format!(
            "| `{}` | {} | {} | {} | {} | {} | {} | {} |\n",
            self.id, self.theory, self.algorithm, self.before, self.after, history, news, traps
        )
    }
}

struct Ledger {
    markdown: String,
    approval_digest: String,
    qualified: bool,
}

impl Ledger {
    fn release(&self, approved: Option<&str>) -> Result<()> {
        if !self.qualified {
            bail!("release blocked: both desks require paired evidence");
        }
        ensure!(
            approved == Some(&self.approval_digest),
            "release blocked: independent evidence approval missing or stale"
        );
        Ok(())
    }
}

fn ledger(current: &str, base: Option<&str>, tests: bool) -> Result<Ledger> {
    let bytes = fs::read(REGISTRY)?;
    let rows: Vec<Row> = serde_json::from_slice(&bytes)?;
    let mut ids = BTreeSet::new();
    let mut regressions = BTreeSet::new();
    for row in &rows {
        row.validate()?;
        ensure!(
            ids.insert(&row.id) && row.id != "ledger",
            "duplicate or reserved study ID"
        );
        ensure!(
            regressions.insert(&row.regression),
            "each new revision needs its own named regression"
        );
    }
    let baseline = base.map(|b| fingerprint(Some(b))).transpose()?;
    if let Some(oid) = base {
        if !git(&["ls-tree", oid, "--", REGISTRY], &[])?.is_empty() {
            let old: Vec<Row> =
                serde_json::from_slice(&git(&["show", &format!("{oid}:{REGISTRY}")], &[])?)?;
            ensure!(rows.starts_with(&old), "study history is append-only");
            // Existing results (including negative ones) may not be rewritten or deleted.
            let prior = git(
                &[
                    "ls-tree",
                    "-r",
                    "--name-only",
                    "-z",
                    oid,
                    "--",
                    "docs/studies",
                ],
                &[],
            )?;
            for path in prior.split(|b| *b == 0).filter(|p| !p.is_empty()) {
                let file = std::str::from_utf8(path)?;
                if file != REGISTRY && file.ends_with(".json") {
                    git(&["diff", "--quiet", oid, "--", file], &[])
                        .context("published results are immutable")?;
                }
            }
        }
    }
    let mut markdown = format!("{BEGIN}\n");
    let mut bundle = Sha256::new();
    archive::verify(base, &mut bundle)?;
    // A previous approval cannot certify changes to the evidence rules themselves.
    for file in [
        include_bytes!("main.rs").as_slice(),
        include_bytes!("archive.rs").as_slice(),
        include_bytes!("replication.rs").as_slice(),
        include_bytes!("paired.rs").as_slice(),
        include_bytes!("../shared/sign.rs").as_slice(),
        include_bytes!("attribution.rs").as_slice(),
        include_bytes!("tests.rs").as_slice(),
        include_bytes!("../../.github/workflows/publish-image.yml").as_slice(),
    ] {
        bundle.update(Sha256::digest(file));
    }
    bundle.update(Sha256::digest(bytes));
    let mut qualified = true;
    for desk in DESKS {
        let title = if desk == Mandate::ShortTerm {
            "Short-term · tactical"
        } else {
            "Long-term · ownership"
        };
        writeln!(markdown,"\n### {title}\n\n| Study | Economic theory | Mathematical rule | Before | After | Historical gain & evidence | News → rule | Trap & opportunity cost |\n|---|---|---|---|---|---|---|---|")?;
        let mut found = false;
        for row in rows.iter().rev().filter(|r| r.mandate == desk) {
            let result = row.evaluate(&mut bundle)?;
            markdown.push_str(&row.markdown(result.as_ref()));
            if !found {
                ensure!(
                    row.after_source == current,
                    "{desk}: new logic requires a new study for {current}"
                );
                if let Some(b) = baseline.as_ref().filter(|b| b.as_str() != current) {
                    ensure!(
                        &row.before_source == b,
                        "{desk}: incorrect baseline, expected {b}"
                    );
                }
                if tests {
                    row.regression_check()?;
                }
                if !result.as_ref().is_some_and(|r| r.blockers.is_empty()) {
                    eprintln!("{desk}: no qualifying paired performance evidence");
                    qualified = false;
                }
                found = true;
            }
        }
        ensure!(found, "missing desk: {desk}");
    }
    write!(markdown, "\n{END}")?;
    Ok(Ledger {
        markdown,
        approval_digest: hex::encode(bundle.finalize()),
        qualified,
    })
}

fn main() -> Result<()> {
    let args = Args::parse();
    match args.action {
        Action::Fingerprint { base } => println!("{}", fingerprint(base.as_deref())?),
        Action::Reproduce { inputs } => archive::reproduce(&inputs)?,
        Action::Receipt { run_dir, inputs } => replication::emit(&run_dir, &inputs)?,
        Action::Compare { input, trader } => {
            let desk = Mandate::from_slug(&trader).context("unrecognized trader")?;
            let study: Study = serde_json::from_slice(&fs::read(input)?)?;
            let report = study.evaluate(desk, Utc::now().date_naive())?;
            eprintln!("Single-run diagnostics only; no replication or promotion approval.");
            println!("{}", serde_json::to_string_pretty(&report)?);
            ensure!(
                report.blockers.is_empty(),
                "not qualified for an improvement claim"
            );
        }
        action => {
            let base = match &action {
                Action::Check { base } => base.as_deref(),
                _ => None,
            };
            let report = ledger(&fingerprint(None)?, base, !matches!(action, Action::Render))?;
            if matches!(action, Action::Render) {
                println!("{}", report.markdown);
                return Ok(());
            }
            let readme = fs::read_to_string("README.md")?;
            ensure!(
                readme.matches(BEGIN).count() == 1
                    && readme.matches(END).count() == 1
                    && readme.contains(&report.markdown),
                "README study table differs; run render and replace the marked section"
            );
            eprintln!("Evidence bundle: {}", report.approval_digest);
            if matches!(action, Action::Release) {
                report.release(env::var("APPROVED_TRADER_EVIDENCE").ok().as_deref())?;
            }
        }
    }
    Ok(())
}
