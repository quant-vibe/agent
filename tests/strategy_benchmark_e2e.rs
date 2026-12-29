//! End-to-end verification of the strategy benchmark pipeline using real compiled binaries:
//!
//! 1. Generates valid XNYS daily OHLCV JSON bar files for `SPY` + 6 equities in a temp dir.
//! 2. Runs `strategy_benchmark build-dataset` and validates the output pack through the real
//!    `ai_benchmark validate-dataset --json` binary (`causal_bounds_verified == true`).
//! 3. Runs `strategy_benchmark walk-forward --out-dir ... --json` and validates both emitted
//!    series (`benchmark-input-incumbent.json` and `benchmark-input-candidate.json`) through
//!    the real `quant-agent benchmark --input ... --json` binary.

use chrono::{Duration, NaiveDate};
use quant_agent::permission::is_xnys_trading_day;
use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::process::Command;

fn cargo_bin_path(name: &str, is_example: bool) -> std::path::PathBuf {
    // Derive target/debug from the running test executable path (`.../deps/<test-bin>`).
    let exe = std::env::current_exe().expect("current_exe");
    let debug_dir = exe
        .parent()
        .and_then(|p| p.parent())
        .expect("target debug dir");
    let candidate = if is_example {
        debug_dir.join("examples").join(name)
    } else {
        debug_dir.join(name)
    };
    if candidate.exists() {
        return candidate;
    }
    // Compile the requested binary on demand when invoked directly via `--test strategy_benchmark_e2e`.
    let mut cmd = Command::new(env!("CARGO"));
    cmd.arg("build")
        .arg("--offline")
        .arg("--locked")
        .current_dir(env!("CARGO_MANIFEST_DIR"));
    if is_example {
        cmd.args(["--example", name]);
    } else {
        cmd.args(["--bin", name]);
    }
    let status = cmd.status().expect("cargo build helper binary");
    assert!(
        status.success(),
        "failed building required binary `{name}` (is_example={is_example})"
    );
    assert!(
        candidate.exists(),
        "expected compiled binary at {}",
        candidate.display()
    );
    candidate
}

fn write_xnys_bars(dir: &Path, num_sessions: usize) {
    fs::create_dir_all(dir).expect("mkdir bars");
    let mut dates = Vec::with_capacity(num_sessions);
    let mut d = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
    while dates.len() < num_sessions {
        if is_xnys_trading_day(d) {
            dates.push(d);
        }
        d += Duration::days(1);
    }

    let specs: &[(&str, f64, f64, f64)] = &[
        ("SPY", 500.0, 0.00055, 0.0055),
        ("NVDA", 120.0, 0.00140, 0.0120),
        ("MSFT", 410.0, 0.00080, 0.0080),
        ("AAPL", 215.0, 0.00070, 0.0075),
        ("AMZN", 190.0, 0.00105, 0.0095),
        ("META", 520.0, 0.00110, 0.0105),
        ("AVGO", 165.0, 0.00125, 0.0110),
    ];

    for (idx, &(sym, start_px, drift, amp)) in specs.iter().enumerate() {
        let mut px = start_px;
        let mut bars = Vec::with_capacity(dates.len());
        for (i, &date) in dates.iter().enumerate() {
            let wave = ((i as f64 * 0.27) + (idx as f64 * 0.9)).sin() * amp;
            let open = px * (1.0 + wave * 0.2);
            let close = (px * (1.0 + drift + wave)).max(1.0);
            let high = open.max(close) * 1.006;
            let low = open.min(close) * 0.994;
            bars.push(json!({
                "date": date.to_string(),
                "open": (open * 100.0).round() / 100.0,
                "high": (high * 100.0).round() / 100.0,
                "low": (low * 100.0).round() / 100.0,
                "close": (close * 100.0).round() / 100.0,
                "volume": 2_500_000.0
            }));
            px = close;
        }
        fs::write(
            dir.join(format!("{sym}.json")),
            serde_json::to_string_pretty(&bars).unwrap(),
        )
        .unwrap();
    }
}

#[test]
fn strategy_benchmark_builds_valid_mcp_dataset_and_runs_quant_agent_benchmark_e2e() {
    let strategy_bin = cargo_bin_path("strategy_benchmark", true);
    let ai_bench_bin = cargo_bin_path("ai_benchmark", true);
    let agent_bin = cargo_bin_path("quant-agent", false);

    let tmp = tempfile::tempdir().expect("tempdir");
    let bars_dir = tmp.path().join("bars");
    let dataset_dir = tmp.path().join("dataset-v1");
    let wf_dir = tmp.path().join("walk-forward");
    write_xnys_bars(&bars_dir, 140);

    // 1. Build a checksummed `controlled-mcp-dataset-v1` pack from raw OHLCV JSON bars.
    let build_out = Command::new(&strategy_bin)
        .args([
            "build-dataset",
            "--bars-dir",
            bars_dir.to_str().unwrap(),
            "--out-dir",
            dataset_dir.to_str().unwrap(),
            "--dataset-id",
            "e2e-pack-01",
            "--max-sessions",
            "15",
            "--json",
        ])
        .output()
        .expect("run strategy_benchmark build-dataset");
    assert!(
        build_out.status.success(),
        "build-dataset failed: {}",
        String::from_utf8_lossy(&build_out.stderr)
    );
    let build_json: Value = serde_json::from_slice(&build_out.stdout).expect("parse build json");
    assert_eq!(build_json["session_count"].as_u64(), Some(15));
    assert!(dataset_dir.join("inputs.sha256").is_file());

    // 2. Validate the built dataset pack strictly offline via the real `ai_benchmark` binary.
    let val_out = Command::new(&ai_bench_bin)
        .args([
            "validate-dataset",
            "--dataset",
            dataset_dir.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run ai_benchmark validate-dataset");
    assert!(
        val_out.status.success(),
        "ai_benchmark validate-dataset rejected built pack: {}",
        String::from_utf8_lossy(&val_out.stderr)
    );
    let val_json: Value = serde_json::from_slice(&val_out.stdout).expect("parse validate json");
    assert_eq!(val_json["causal_bounds_verified"].as_bool(), Some(true));
    assert_eq!(val_json["dataset_id"].as_str(), Some("e2e-pack-01"));
    assert_eq!(val_json["session_count"].as_u64(), Some(15));

    // 3. Run the strictly causal paired walk-forward (1x & 2x friction + block bootstrap).
    let wf_out = Command::new(&strategy_bin)
        .args([
            "walk-forward",
            "--bars-dir",
            bars_dir.to_str().unwrap(),
            "--out-dir",
            wf_dir.to_str().unwrap(),
            "--bootstrap-reps",
            "200",
            "--json",
        ])
        .output()
        .expect("run strategy_benchmark walk-forward");
    assert!(
        wf_out.status.success(),
        "walk-forward failed: {}",
        String::from_utf8_lossy(&wf_out.stderr)
    );
    let wf_json: Value = serde_json::from_slice(&wf_out.stdout).expect("parse wf json");
    assert_eq!(wf_json["approval"].as_str(), Some("unproven"));
    assert_eq!(wf_json["eligible_for_promotion"].as_bool(), Some(false));
    assert_eq!(wf_json["sessions"].as_u64(), Some(90));
    assert!(wf_json["candidate_1x"]["cumulative_return_pct"]
        .as_f64()
        .is_some());
    assert!(wf_json["bootstrap"]["prob_candidate_beats_incumbent_1x"]
        .as_f64()
        .is_some());

    // 4. Verify both emitted series pass through `quant-agent benchmark --input ... --json`.
    for arm in ["incumbent", "candidate"] {
        let series_path = wf_dir.join(format!("benchmark-input-{arm}.json"));
        assert!(series_path.is_file(), "missing {}", series_path.display());
        let qa_out = Command::new(&agent_bin)
            .args(["benchmark", "--input", series_path.to_str().unwrap(), "--json"])
            .output()
            .expect("run quant-agent benchmark");
        assert!(
            qa_out.status.success(),
            "quant-agent benchmark failed for {arm}: {}",
            String::from_utf8_lossy(&qa_out.stderr)
        );
        let qa_json: Value = serde_json::from_slice(&qa_out.stdout).expect("parse qa json");
        assert_eq!(qa_json["traders"][0]["trader_id"].as_str(), Some("system-short-term-alpha"));
        assert_eq!(qa_json["traders"][0]["sample_count"].as_u64(), Some(90));
        assert!(qa_json["traders"][0]["net_compounded_return_pct"].as_f64().is_some());
        assert!(qa_json["traders"][0]["stress_2x_compounded_return_pct"].as_f64().is_some());
    }
}
