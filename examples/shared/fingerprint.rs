//! Canonical strategy fingerprint helper shared across `trader_evidence`,
//! `benchmark_monitor`, and `ai_benchmark`.
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;

pub(crate) const SOURCES: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "src",
    "templates",
    "proto",
    "agent_config.example.txtpb",
];

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum RepoFingerprintOutcome {
    Computed(String),
    DirtyWorktree,
    Unavailable,
}

pub(crate) fn is_lower_hex(s: &str, n: usize) -> bool {
    s.len() == n
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn run_git(repo_root: &Path, args: &[&str], paths: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(args)
        .args(paths)
        .output()?;
    ensure!(
        out.status.success(),
        "cannot establish clean tracked source or revision: {}",
        args[0]
    );
    Ok(out.stdout)
}

#[allow(dead_code)]
pub(crate) fn git_toplevel(dir: &Path) -> Result<PathBuf> {
    let out = run_git(dir, &["rev-parse", "--show-toplevel"], &[])?;
    let raw = std::str::from_utf8(&out).context("git top-level path is not valid UTF-8")?;
    let trimmed = raw.trim();
    ensure!(!trimmed.is_empty(), "git top-level path is empty");
    Ok(PathBuf::from(trimmed))
}

/// Computes the canonical strategy fingerprint matching `trader_evidence fingerprint`.
///
/// - `Some(oid)`: hashes `git ls-tree -rz --full-tree --format="%(objectmode) %(objectname) 0%x09%(path)" <oid> -- SOURCES`.
/// - `None`: requires clean tracked `SOURCES` (no unstaged diff, no untracked files) and hashes
///   `git ls-files --stage -z -- SOURCES`.
#[allow(dead_code)]
pub(crate) fn strategy_fingerprint_in(repo_root: &Path, base: Option<&str>) -> Result<String> {
    let bytes = match base {
        Some(oid) => {
            ensure!(
                is_lower_hex(oid, 40) || is_lower_hex(oid, 64),
                "base must be a full commit ID"
            );
            run_git(
                repo_root,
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
            run_git(repo_root, &["diff", "--quiet", "--"], SOURCES)?;
            ensure!(
                run_git(
                    repo_root,
                    &["ls-files", "--others", "--exclude-standard", "-z", "--"],
                    SOURCES
                )?
                .is_empty(),
                "stage new strategy files first"
            );
            run_git(repo_root, &["ls-files", "--stage", "-z", "--"], SOURCES)?
        }
    };
    ensure!(!bytes.is_empty(), "empty strategy tree");
    Ok(hex::encode(Sha256::digest(bytes)))
}

/// Inspects `repo_root` itself (never walking up to an enclosing parent repository) and computes
/// its staged strategy fingerprint if clean under `SOURCES`.
#[allow(dead_code)]
pub(crate) fn inspect_repo_root_fingerprint(repo_root: &Path) -> RepoFingerprintOutcome {
    let Ok(top) = git_toplevel(repo_root) else {
        return RepoFingerprintOutcome::Unavailable;
    };
    let (Ok(canon_top), Ok(canon_root)) = (top.canonicalize(), repo_root.canonicalize()) else {
        return RepoFingerprintOutcome::Unavailable;
    };
    if canon_top != canon_root {
        return RepoFingerprintOutcome::Unavailable;
    }

    let diff_out = match Command::new("git")
        .arg("-C")
        .arg(&canon_root)
        .args(["diff", "--quiet", "--"])
        .args(SOURCES)
        .output()
    {
        Ok(out) => out,
        Err(_) => return RepoFingerprintOutcome::Unavailable,
    };
    match diff_out.status.code() {
        Some(0) => {}
        Some(1) => return RepoFingerprintOutcome::DirtyWorktree,
        _ => return RepoFingerprintOutcome::Unavailable,
    }

    match run_git(
        &canon_root,
        &["ls-files", "--others", "--exclude-standard", "-z", "--"],
        SOURCES,
    ) {
        Ok(untracked) if !untracked.is_empty() => return RepoFingerprintOutcome::DirtyWorktree,
        Ok(_) => {}
        Err(_) => return RepoFingerprintOutcome::Unavailable,
    }

    match run_git(
        &canon_root,
        &["ls-files", "--stage", "-z", "--"],
        SOURCES,
    ) {
        Ok(bytes) if !bytes.is_empty() => {
            RepoFingerprintOutcome::Computed(hex::encode(Sha256::digest(bytes)))
        }
        _ => RepoFingerprintOutcome::Unavailable,
    }
}
