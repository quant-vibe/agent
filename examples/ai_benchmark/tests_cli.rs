//! Zero-mock regression tests for dataset & `fs_safe` security, multi-round MCP tool error
//! recovery, remaining MCP tools & indicators, loopback HTTP MCP error paths, and CLI + shell
//! wrapper validation guards.

use crate::ai_client::{build_hardened_openai_client, AiClientConfig};
use crate::controlled_mcp::ControlledMcpServer;
use crate::dataset::{parse_weekday_date, DatasetPack, HistoricalBar};
use crate::execution::run_arm_trial;
use crate::fs_safe::{create_private_output_dir, normalize_dir_for_lstat, write_file_noclobber};
use crate::mcp_http::{default_loopback_ip, start_loopback_http_server};
use crate::portfolio::{
    average_true_range_14, resolve_template, simple_moving_average, wilder_rsi_14,
};
use crate::replay::replay_arm_transcript;
use crate::tests::write_real_frozen_dataset;
use crate::tests_e2e::{
    chat_final_json_reply, chat_tool_calls_reply, hold_decision, LoopbackOpenAiServer,
};
use crate::tests_replay::mutate_json_file;
use crate::{run_cli, Cli};
use clap::Parser;
use hyper::StatusCode;
use quant_agent::mandate::Mandate;
use serde_json::{json, Value};
use std::fs;
use std::net::{IpAddr, Ipv6Addr};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

#[test]
fn dataset_and_fs_safe_security_regressions() {
    // 1. Single-sided bar bid without ask fails closed.
    let d1 = TempDir::new().unwrap();
    write_real_frozen_dataset(d1.path(), false);
    mutate_json_file(d1.path(), "bars/AAPL.json", |v| {
        v[0]["bid"] = json!(99.5);
    });
    assert!(DatasetPack::load(d1.path()).is_err());

    // 2. Negative quote volume fails closed.
    let d2 = TempDir::new().unwrap();
    write_real_frozen_dataset(d2.path(), false);
    mutate_json_file(d2.path(), "snapshots/2026-01-05.json", |v| {
        v["quotes"]["AAPL"]["volume"] = json!(-10.0);
    });
    assert!(DatasetPack::load(d2.path()).is_err());

    // 3. Expired option contract in options_chains.calls fails closed.
    let d3 = TempDir::new().unwrap();
    write_real_frozen_dataset(d3.path(), false);
    mutate_json_file(d3.path(), "snapshots/2026-01-05.json", |v| {
        v["options_chains"]["AAPL"]["calls"] = json!([{
            "occ_symbol": "AAPL260105C00100000",
            "expiration": "2026-01-05",
            "strike": 100.0
        }]);
    });
    assert!(DatasetPack::load(d3.path()).is_err());

    // 4. Future embedded generated_at_utc inside desk card fails closed.
    let d4 = TempDir::new().unwrap();
    write_real_frozen_dataset(d4.path(), false);
    mutate_json_file(d4.path(), "snapshots/2026-01-05.json", |v| {
        v["desk_cards"]["AAPL"]["generated_at_utc"] = json!("2026-01-06T12:00:00Z");
    });
    assert!(DatasetPack::load(d4.path()).is_err());

    // 5. Strict `<` on news.available_at_utc == snap.as_of_utc fails closed.
    let d5 = TempDir::new().unwrap();
    write_real_frozen_dataset(d5.path(), false);
    mutate_json_file(d5.path(), "snapshots/2026-01-05.json", |v| {
        v["news"][0]["available_at_utc"] = json!("2026-01-05T21:00:00Z");
    });
    assert!(DatasetPack::load(d5.path()).is_err());

    // 6. Unlisted empty subdirectory inside dataset fails exact-closure check.
    let d6 = TempDir::new().unwrap();
    write_real_frozen_dataset(d6.path(), false);
    fs::create_dir(d6.path().join("stray_empty_dir")).unwrap();
    assert!(DatasetPack::load(d6.path()).is_err());

    // 7. normalize_dir_for_lstat strips `/` and `/.`; dangling-link/. rejected; 0700/0600 enforced.
    let fs_tmp = TempDir::new().unwrap();
    let fresh_dot = fs_tmp.path().join("fresh-dir").join(".");
    assert_eq!(
        normalize_dir_for_lstat(&fresh_dot),
        fs_tmp.path().join("fresh-dir")
    );
    let created = create_private_output_dir(&fresh_dot).unwrap();
    assert_eq!(created, fs_tmp.path().join("fresh-dir"));
    let fpath = created.join("secret.json");
    write_file_noclobber(&fpath, b"{}", 0o600).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&created).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&fpath).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let dangling = fs_tmp.path().join("dangling-link");
        std::os::unix::fs::symlink(fs_tmp.path().join("does-not-exist"), &dangling).unwrap();
        assert!(create_private_output_dir(&dangling.join(".")).is_err());
    }
}

#[tokio::test]
async fn tool_error_recovery_remaining_mcp_tools_indicators_and_http_mcp_errors() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();

    // 1. Multi-round tool error -> recovery (blank "" args -> normalized "{}", error -> valid call).
    let srv = LoopbackOpenAiServer::start(
        "canary-recover",
        Arc::new(|req, _idx| {
            let tool_msgs = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|m| m["role"] == "tool")
                .count();
            if tool_msgs == 0 {
                chat_tool_calls_reply(json!([{
                    "id": "call_bad",
                    "type": "function",
                    "function": { "name": "quantvibe_unknown_tool", "arguments": "" }
                }]))
            } else if tool_msgs == 1 {
                chat_tool_calls_reply(json!([{
                    "id": "call_ok",
                    "type": "function",
                    "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                }]))
            } else {
                chat_final_json_reply(hold_decision())
            }
        }),
    )
    .await;

    let cfg = AiClientConfig {
        base_url: srv.base_url.clone(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-recover".to_owned(),
        temperature: Some(0.0),
        seed: Some(1),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };
    let (client, ep) = build_hardened_openai_client(&cfg).await.unwrap();
    let tr = run_arm_trial(
        &client,
        &ep,
        &cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &st_tpl,
        100_000.0,
        1,
    )
    .await
    .unwrap();
    assert_eq!(tr.sessions[0].inference.mcp_trace.len(), 2);
    assert!(tr.sessions[0].inference.mcp_trace[0].is_error);
    assert!(!tr.sessions[0].inference.mcp_trace[1].is_error);
    assert!(replay_arm_transcript(Arc::clone(&pack), &tr, &st_tpl).is_ok());

    // Exhausting max_tool_rounds=1 fails cleanly.
    let mut tiny_cfg = cfg.clone();
    tiny_cfg.max_tool_rounds = 1;
    assert!(run_arm_trial(
        &client,
        &ep,
        &tiny_cfg,
        Arc::clone(&pack),
        Mandate::ShortTerm,
        &st_tpl,
        100_000.0,
        1,
    )
    .await
    .is_err());
    srv.shutdown().await;

    // 2. Remaining 4 MCP tools + indicators (flat Wilder RSI == 50.0, SMA, ATR).
    let d05 = parse_weekday_date("2026-01-05", "d").unwrap();
    let mcp = Arc::new(
        ControlledMcpServer::new(
            Arc::clone(&pack),
            Mandate::ShortTerm,
            st_tpl.clone(),
            "t_tools",
            d05,
        )
        .unwrap(),
    );
    let opp = mcp.dispatch_tool_call(
        "quantvibe_discover_opportunities",
        json!({"categories": ["tech"]}),
    );
    let opp_val: Value = serde_json::from_str(&opp.content_text).unwrap();
    assert!(!opp.is_error && opp_val["count"] == json!(1));

    let opt = mcp.dispatch_tool_call(
        "quantvibe_get_options_chain",
        json!({"symbol": "AAPL", "expiration": "2026-02-20"}),
    );
    let opt_val: Value = serde_json::from_str(&opt.content_text).unwrap();
    assert!(!opt.is_error && opt_val["symbol"] == json!("AAPL"));

    let wl = mcp.dispatch_tool_call("quantvibe_get_agent_watchlist", json!({}));
    let wl_val: Value = serde_json::from_str(&wl.content_text).unwrap();
    assert!(!wl.is_error && wl_val["watchlist"].as_array().unwrap().len() == 2);

    let foc = mcp.dispatch_tool_call("quantvibe_get_agent_focus", json!({}));
    let foc_val: Value = serde_json::from_str(&foc.content_text).unwrap();
    assert!(!foc.is_error && foc_val["focus_categories"] == json!(["tech"]));

    assert_eq!(wilder_rsi_14(&vec![100.0; 16]), Some(50.0));
    assert_eq!(simple_moving_average(&[10.0, 20.0, 30.0], 3), Some(20.0));
    let flat_bars: Vec<HistoricalBar> = (0..16)
        .map(|i| HistoricalBar {
            date: format!("2025-12-{:02}", i + 1),
            open: 100.0,
            high: 102.0,
            low: 98.0,
            close: 100.0,
            volume: 1000.0,
            bid: None,
            ask: None,
        })
        .collect();
    let bar_refs: Vec<&HistoricalBar> = flat_bars.iter().collect();
    assert!((average_true_range_14(&bar_refs).unwrap() - 4.0).abs() < 1e-12);

    // 3. Loopback HTTP MCP error paths: duplicate Authorization -> 401, oversized -> 413,
    // unknown path -> 404, malformed JSON -> -32700, notification -> 202, and IPv6 ::1.
    let handle = start_loopback_http_server(
        Arc::clone(&mcp),
        default_loopback_ip(),
        0,
        "tok-err".to_owned(),
    )
    .await
    .unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    let mut dup_headers = reqwest::header::HeaderMap::new();
    dup_headers.append(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_static("Bearer tok-err"),
    );
    dup_headers.append(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_static("Bearer tok-err"),
    );
    let dup_res = http
        .post(&handle.mcp_url)
        .headers(dup_headers)
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(dup_res.status(), StatusCode::UNAUTHORIZED);

    let big_res = http
        .post(&handle.mcp_url)
        .bearer_auth("tok-err")
        .body(vec![b'a'; 1200 * 1024])
        .send()
        .await
        .unwrap();
    assert_eq!(big_res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let nf_res = http
        .get(format!("http://{}/does-not-exist", handle.bind_addr))
        .send()
        .await
        .unwrap();
    assert_eq!(nf_res.status(), StatusCode::NOT_FOUND);

    let parse_err: Value = http
        .post(&handle.mcp_url)
        .bearer_auth("tok-err")
        .body("{not-json")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(parse_err["error"]["code"], json!(-32700));

    let notif_res = http
        .post(&handle.mcp_url)
        .bearer_auth("tok-err")
        .json(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
        .send()
        .await
        .unwrap();
    assert_eq!(notif_res.status(), StatusCode::ACCEPTED);
    handle.shutdown().await;

    if let Ok(v6) =
        start_loopback_http_server(mcp, IpAddr::V6(Ipv6Addr::LOCALHOST), 0, "tok-v6".to_owned())
            .await
    {
        let hz = http
            .get(format!(
                "http://[{}]:{}/healthz",
                v6.bind_addr.ip(),
                v6.bind_addr.port()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(hz.status(), StatusCode::OK);
        v6.shutdown().await;
    }
}

#[tokio::test]
async fn cli_validation_run_paired_baseline_and_wrapper_script_guards() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let ds = dir.path().to_str().unwrap();
    let frozen_template = "examples/ai_benchmark/fixtures/2026-12-23/system-short-term-alpha.md";

    // 1. validate-dataset via run_cli succeeds.
    let cli = Cli::try_parse_from([
        "ai_benchmark",
        "validate-dataset",
        "--dataset",
        ds,
        "--json",
    ])
    .unwrap();
    assert!(run_cli(cli).await.is_ok());

    // 2. Fail-closed CLI rejections: bad timeout, cross-desk template, orphaned --run-id,
    // and mismatched --before-source vs frozen baseline.
    let out_parent = TempDir::new().unwrap();
    let bad_timeout = Cli::try_parse_from([
        "ai_benchmark",
        "run-arm",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--out-dir",
        out_parent.path().join("t-err").to_str().unwrap(),
        "--timeout-secs",
        "2",
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    assert!(run_cli(bad_timeout).await.is_err());

    let cross_desk = Cli::try_parse_from([
        "ai_benchmark",
        "run-arm",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--template",
        "system-long-term-player",
        "--out-dir",
        out_parent.path().join("cd-err").to_str().unwrap(),
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    assert!(run_cli(cross_desk).await.is_err());

    let orphan_run_id = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--out-dir",
        out_parent.path().join("orph-err").to_str().unwrap(),
        "--run-id",
        "run-orphan",
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    assert!(run_cli(orphan_run_id).await.is_err());

    let bad_src_vs_baseline = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--before-template",
        frozen_template,
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        &"1".repeat(64),
        "--after-source",
        &"2".repeat(64),
        "--out-dir",
        out_parent.path().join("bs-err").to_str().unwrap(),
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    assert!(run_cli(bad_src_vs_baseline).await.is_err());

    // 3. End-to-end run-paired via run_cli_with_repo_root against a real temporary git repo:
    // verifies --baseline-file requirement, real --after-source git fingerprint check, dirty-tree
    // fail-closed, --trials 1 bundle withholding, --trials 2 bundle emission, and full command flags.
    let cand_repo = TempDir::new().unwrap();
    fs::create_dir_all(cand_repo.path().join("src")).unwrap();
    fs::create_dir_all(cand_repo.path().join("templates")).unwrap();
    fs::create_dir_all(cand_repo.path().join("proto")).unwrap();
    fs::write(cand_repo.path().join("Cargo.toml"), b"[package]\nname = \"c\"\n").unwrap();
    fs::write(cand_repo.path().join("Cargo.lock"), b"# lock\n").unwrap();
    fs::write(cand_repo.path().join("src/lib.rs"), b"pub fn v() -> u8 { 1 }\n").unwrap();
    fs::write(cand_repo.path().join("templates/a.md"), b"# tpl\n").unwrap();
    fs::write(cand_repo.path().join("proto/README"), b"proto\n").unwrap();
    fs::write(cand_repo.path().join("agent_config.example.txtpb"), b"# cfg\n").unwrap();
    for args in [
        &["init", "-q"][..],
        &["config", "user.name", "QuantVibe Test"][..],
        &["config", "user.email", "test@example.com"][..],
        &["add", "-A"][..],
        &["commit", "-q", "-m", "init"][..],
    ] {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(cand_repo.path())
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?} failed");
    }
    let after_src = crate::fingerprint::strategy_fingerprint_in(cand_repo.path(), None).unwrap();
    let before_src = "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01";
    assert_ne!(after_src, before_src);

    // 3a. Omitting --baseline-file with --before-source/--after-source fails closed.
    let no_baseline = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--before-source",
        before_src,
        "--after-source",
        &after_src,
        "--out-dir",
        out_parent.path().join("no-bl-err").to_str().unwrap(),
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    let err = crate::run_cli_with_repo_root(no_baseline, Some(cand_repo.path()))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("--baseline-file"), "unexpected err: {err}");

    // 3b. Arbitrary wrong --after-source fails closed against computed strategy fingerprint.
    let bad_after = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--before-template",
        frozen_template,
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        before_src,
        "--after-source",
        &"a".repeat(64),
        "--out-dir",
        out_parent.path().join("bad-after-err").to_str().unwrap(),
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    let err = crate::run_cli_with_repo_root(bad_after, Some(cand_repo.path()))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("--after-source"), "unexpected err: {err}");

    // 3c. Dirty unstaged edit in strategy SOURCES fails closed.
    fs::write(cand_repo.path().join("src/lib.rs"), b"pub fn v() -> u8 { 2 }\n").unwrap();
    let dirty_cli = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--before-template",
        frozen_template,
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        before_src,
        "--after-source",
        &after_src,
        "--out-dir",
        out_parent.path().join("dirty-err").to_str().unwrap(),
        "--api-key-env",
        "QV_TEST_MISSING_KEY_999",
    ])
    .unwrap();
    assert!(crate::run_cli_with_repo_root(dirty_cli, Some(cand_repo.path()))
        .await
        .is_err());
    fs::write(cand_repo.path().join("src/lib.rs"), b"pub fn v() -> u8 { 1 }\n").unwrap();

    // 3d. Default --trials for run-paired is 2; --trials 2 emits bundle with all CLI flags recorded.
    let srv = LoopbackOpenAiServer::start(
        "canary-cli-paired",
        Arc::new(|req, _idx| {
            let has_tool = req["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool");
            if !has_tool {
                chat_tool_calls_reply(json!([{
                    "id": "call_q",
                    "type": "function",
                    "function": { "name": "quantvibe_get_quotes", "arguments": "{\"symbols\":[\"AAPL\"]}" }
                }]))
            } else {
                chat_final_json_reply(hold_decision())
            }
        }),
    )
    .await;
    let env_name = "QV_TEST_BENCH_CLI_KEY_PAIRED";
    std::env::set_var(env_name, "canary-cli-paired");
    let paired_parent = out_parent.path().join("analyst's runs");
    fs::create_dir(&paired_parent).unwrap();
    let paired_out = paired_parent.join("cli-paired-ok");
    let candidate_template = "templates/system-short-term-alpha.md";
    let ok_paired = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        candidate_template,
        "--before-template",
        frozen_template,
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        before_src,
        "--after-source",
        &after_src,
        "--run-id",
        "run-cli-01",
        "--verifier-id",
        "verifier-cli",
        "--workspace-id",
        "ws-cli-01",
        "--openai-base-url",
        &srv.base_url,
        "--api-key-env",
        env_name,
        "--max-tool-rounds",
        "7",
        "--timeout-secs",
        "45",
        "--out-dir",
        paired_out.to_str().unwrap(),
        "--json",
    ])
    .unwrap();
    crate::run_cli_with_repo_root(ok_paired, Some(cand_repo.path()))
        .await
        .unwrap();

    assert!(paired_out.join("study.json").is_file());
    assert!(paired_out.join("execution.json").is_file());
    let exec_doc: Value =
        serde_json::from_slice(&fs::read(paired_out.join("execution.json")).unwrap()).unwrap();
    let cmd = exec_doc["command"].as_str().unwrap();
    assert!(cmd.contains(&format!("--before-template {frozen_template} ")));
    assert!(cmd.contains(&format!("--after-template {candidate_template} ")));
    for expected_flag in [
        "--dataset ",
        "--openai-base-url ",
        "--max-tool-rounds 7",
        "--timeout-secs 45",
        "--baseline-file docs/studies/baselines/baseline-2026-12-23.json",
        "--api-key-env QV_TEST_BENCH_CLI_KEY_PAIRED",
        "--trials 2",
    ] {
        assert!(cmd.contains(expected_flag), "missing `{expected_flag}` in command: {cmd}");
    }
    assert!(!cmd.contains("canary-cli-paired"));

    // Pass the saved argument list through a shell, then run the parsed CLI against loopback.
    let quoted = std::process::Command::new("bash")
        .arg("-c")
        .arg(format!(r"printf '%s\0' {cmd}"))
        .output()
        .unwrap();
    assert!(quoted.status.success());
    let argv = String::from_utf8(quoted.stdout).unwrap();
    let rerun = Cli::try_parse_from(argv.split_terminator('\0')).unwrap();
    let crate::Command::RunPaired {
        before_source,
        after_source,
        attempted_variants,
        out_dir,
        ..
    } = &rerun.command
    else {
        panic!("expected run-paired");
    };
    assert_eq!(before_source.as_deref(), Some(before_src));
    assert_eq!(after_source.as_ref(), Some(&after_src));
    assert_eq!(*attempted_variants, Some(1));
    assert_eq!(out_dir.parent(), Some(paired_parent.as_path()));
    assert!(!out_dir.exists());
    let rerun_execution = out_dir.join("execution.json");
    crate::run_cli_with_repo_root(rerun, Some(cand_repo.path()))
        .await
        .unwrap();
    let repeated: Value = serde_json::from_slice(&fs::read(rerun_execution).unwrap()).unwrap();
    assert_ne!(repeated["run_id"], exec_doc["run_id"]);
    assert_eq!(repeated["study_sha256"], exec_doc["study_sha256"]);

    // 3e. Explicit --trials 1 withholds study.json / execution.json.
    let single_out = out_parent.path().join("cli-paired-t1");
    let single_paired = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--before-template",
        frozen_template,
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        before_src,
        "--after-source",
        &after_src,
        "--openai-base-url",
        &srv.base_url,
        "--api-key-env",
        env_name,
        "--trials",
        "1",
        "--out-dir",
        single_out.to_str().unwrap(),
        "--json",
    ])
    .unwrap();
    crate::run_cli_with_repo_root(single_paired, Some(cand_repo.path()))
        .await
        .unwrap();
    std::env::remove_var(env_name);
    srv.shutdown().await;

    assert!(!single_out.join("study.json").exists());
    assert!(!single_out.join("execution.json").exists());
    let single_summary: Value =
        serde_json::from_slice(&fs::read(single_out.join("summary.json")).unwrap()).unwrap();
    assert_eq!(single_summary["trader_evidence_bundle_emitted"], json!(false));

    let before_transcript = paired_out.join("transcript-before-trial-1.json");
    let before_args = [
        "ai_benchmark",
        "replay-transcript",
        "--dataset",
        ds,
        "--transcript",
        before_transcript.to_str().unwrap(),
    ];
    let wrong_template = Cli::try_parse_from(before_args).unwrap();
    let err = run_cli(wrong_template).await.unwrap_err();
    assert!(
        err.to_string().contains("template identity mismatch"),
        "{err}"
    );
    let frozen_replay = Cli::try_parse_from(
        before_args
            .into_iter()
            .chain(["--template", frozen_template]),
    )
    .unwrap();
    run_cli(frozen_replay).await.unwrap();

    let replay_cli = Cli::try_parse_from([
        "ai_benchmark",
        "replay-transcript",
        "--dataset",
        ds,
        "--transcript",
        paired_out
            .join("transcript-after-trial-1.json")
            .to_str()
            .unwrap(),
        "--json",
    ])
    .unwrap();
    run_cli(replay_cli).await.unwrap();

    // 4. Shell wrapper strict offline guards (including env -i unset HOME, disallowed flags, etc.).
    let script = Path::new("scripts/run-controlled-ai-benchmark.sh");
    assert!(script.is_file());
    let path_env = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned());

    let env_i_help = std::process::Command::new("bash")
        .env_clear()
        .env("PATH", &path_env)
        .arg(script)
        .arg("--help")
        .output()
        .unwrap();
    assert!(env_i_help.status.success());
    let help = String::from_utf8(env_i_help.stdout).unwrap();
    assert_eq!(
        help.matches(&format!("--template {frozen_template}"))
            .count(),
        2
    );

    let w_bad_path = out_parent.path().join("w-bad");
    let w_bad_str = w_bad_path.to_str().unwrap();
    let cases: &[(&[&str], &str)] = &[
        (
            &[
                "run-arm",
                "--dataset",
                ds,
                "--desk",
                "short-term-alpha",
                "--out-dir",
                "docs/inside",
            ],
            "outside the Git repository",
        ),
        (
            &["validate-dataset", "--dataset", ds, "--dataset", ds],
            "cannot be specified multiple times",
        ),
        (
            &["validate-dataset", "--dataset", ds, "--json", "--json"],
            "cannot be specified multiple times",
        ),
        (
            &["validate-dataset", "--dataset", "--json"],
            "got flag-like token",
        ),
        (
            &[
                "validate-dataset",
                "--dataset",
                ds,
                "--desk",
                "short-term-alpha",
            ],
            "is not valid for subcommand",
        ),
        (
            &[
                "run-arm",
                "--dataset",
                ds,
                "--desk",
                "short-term-alpha",
                "--out-dir",
                w_bad_str,
                "--template=-bad",
            ],
            "must not start with '-'",
        ),
    ];
    for (args, expected_err) in cases {
        let out = std::process::Command::new("bash")
            .env_clear()
            .env("PATH", &path_env)
            .arg(script)
            .args(*args)
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected failure for args {args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_err),
            "expected `{expected_err}` in stderr for {args:?}, got: {stderr}"
        );
    }
}

#[tokio::test]
async fn dataset_holidays_epochs_preclose_trace_cap_and_http_timeout() {
    use crate::mcp_http::start_loopback_http_server_with_limits;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    // 1. XNYS holiday rejected by parse_weekday_date and DatasetPack::load.
    assert!(parse_weekday_date("2026-01-01", "holiday").is_err()); // New Year's Day
    assert!(parse_weekday_date("2026-06-19", "holiday").is_err()); // Juneteenth
    assert!(parse_weekday_date("2026-01-02", "trading").is_ok());

    // 2. Expanded timestamp keys and integer epoch seconds/millis + string epochs rejected when future.
    // Snapshot 2026-01-05T21:00:00Z = epoch 1_767_646_800 s.
    let future_cases: Vec<(&str, Value)> = vec![
        ("updated_at", json!("2026-01-05T21:00:01Z")),
        ("created_at", json!("2026-01-06T00:00:00Z")),
        ("timestamp", json!("2026-01-05T21:00:01Z")),
        ("event_time", json!("2026-01-05T22:00:00Z")),
        ("ts", json!(1_767_646_801_i64)),
        ("ts", json!(1_767_646_800_001_i64)),
        ("ts", json!("1767646801")),
        ("datetime", json!(1_767_646_801_000_i64)),
        ("period_end", json!("2026-01-06")),
        ("period_end", json!("2026-01-05T21:00:01Z")),
    ];
    for (key, val) in future_cases {
        let d = TempDir::new().unwrap();
        write_real_frozen_dataset(d.path(), false);
        mutate_json_file(d.path(), "snapshots/2026-01-05.json", |v| {
            v["desk_cards"]["AAPL"][key] = val.clone();
        });
        let err = DatasetPack::load(d.path())
            .expect_err(&format!("expected failure for {key}={val}"))
            .to_string();
        assert!(err.contains("causal violation"), "{key}={val}: {err}");
    }

    // Past epoch seconds/millis and period_end pass cleanly.
    let d_ok = TempDir::new().unwrap();
    write_real_frozen_dataset(d_ok.path(), false);
    mutate_json_file(d_ok.path(), "snapshots/2026-01-05.json", |v| {
        v["desk_cards"]["AAPL"]["ts"] = json!(1_767_646_800_i64);
        v["desk_cards"]["AAPL"]["timestamp"] = json!(1_767_646_800_000_i64);
        v["desk_cards"]["AAPL"]["updated_at"] = json!("2026-01-05T21:00:00Z");
        v["desk_cards"]["AAPL"]["period_end"] = json!("2025-12-31");
    });
    assert!(DatasetPack::load(d_ok.path()).is_ok());

    // 3. Intraday snapshot (before 16:00 ET close) withholds same-day full-day OHLCV bar in
    //    quantvibe_get_candlestick and withholds bar fallback in quantvibe_get_quotes.
    let d_intra = TempDir::new().unwrap();
    write_real_frozen_dataset(d_intra.path(), false);
    mutate_json_file(d_intra.path(), "snapshots/2026-01-05.json", |v| {
        v["as_of_utc"] = json!("2026-01-05T19:00:00Z"); // 14:00 ET (before 16:00 ET close)
        v["quotes"].as_object_mut().unwrap().remove("AAPL");
        v["quotes"]["MSFT"]["as_of_utc"] = json!("2026-01-05T19:00:00Z");
        v["ground_truth"]["AAPL"]["as_of_utc"] = json!("2026-01-05T19:00:00Z");
        v["ground_truth"]["MSFT"]["as_of_utc"] = json!("2026-01-05T19:00:00Z");
    });
    let intra_pack = Arc::new(DatasetPack::load(d_intra.path()).unwrap());
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();
    let d05 = parse_weekday_date("2026-01-05", "d").unwrap();
    let intra_mcp = ControlledMcpServer::new(
        Arc::clone(&intra_pack),
        Mandate::ShortTerm,
        st_tpl.clone(),
        "intra",
        d05,
    )
    .unwrap();
    let candle = intra_mcp.dispatch_tool_call("quantvibe_get_candlestick", json!({"symbol": "AAPL"}));
    assert!(!candle.is_error);
    let candle_val: Value = serde_json::from_str(&candle.content_text).unwrap();
    assert_eq!(candle_val["bars_count"], json!(1));
    assert_eq!(candle_val["latest_close"], json!(99.0));
    let recent = candle_val["recent_bars"].as_array().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0]["date"], json!("2026-01-02"));
    assert!(
        !recent.iter().any(|b| b["date"] == json!("2026-01-05")),
        "pre-close candlestick must not expose 2026-01-05 full-day bar: {candle_val}"
    );
    let q_res = intra_mcp.dispatch_tool_call("quantvibe_get_quotes", json!({"symbols": ["AAPL"]}));
    let q_val: Value = serde_json::from_str(&q_res.content_text).unwrap();
    assert!(
        q_val["quotes"].get("AAPL").is_none(),
        "pre-close quote lookup must not fall back to full-day bar: {q_val}"
    );
    // Early close check: 2026-12-24 closes at 13:00 ET (18:00 UTC).
    let xmas_eve = parse_weekday_date("2026-12-24", "xmas_eve").unwrap();
    assert_eq!(
        crate::dataset::session_close_utc(xmas_eve).unwrap().to_rfc3339(),
        "2026-12-24T18:00:00+00:00"
    );

    // 4. Bounded trace retention in HTTP mode (including denied calls) + read timeout on slow body.
    let d_http = TempDir::new().unwrap();
    write_real_frozen_dataset(d_http.path(), false);
    let http_pack = Arc::new(DatasetPack::load(d_http.path()).unwrap());
    let capped_mcp = Arc::new(
        ControlledMcpServer::new(http_pack, Mandate::ShortTerm, st_tpl, "cap", d05)
            .unwrap()
            .with_max_trace_entries(4),
    );
    let handle = start_loopback_http_server_with_limits(
        Arc::clone(&capped_mcp),
        default_loopback_ip(),
        0,
        "tok-cap".to_owned(),
        2,
        Duration::from_millis(250),
    )
    .await
    .unwrap();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    for i in 0..10 {
        let name = if i % 2 == 0 {
            "quantvibe_get_agent_focus"
        } else {
            "quantvibe_get_desk_card" // denied for ShortTerm
        };
        let _ = http
            .post(&handle.mcp_url)
            .bearer_auth("tok-cap")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": i,
                "method": "tools/call",
                "params": {"name": name, "arguments": {}}
            }))
            .send()
            .await
            .unwrap();
    }
    let trace = capped_mcp.snapshot_trace();
    assert_eq!(trace.len(), 4);
    assert_eq!(trace.first().unwrap().seq, 6);
    assert_eq!(trace.last().unwrap().seq, 9);

    // Stalled body hits 408 Request Timeout rather than hanging forever.
    let mut stream = TcpStream::connect(handle.bind_addr).await.unwrap();
    stream
        .write_all(
            b"POST /api/v1/platform/mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer tok-cap\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{",
        )
        .await
        .unwrap();
    let mut buf = vec![0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf))
        .await
        .expect("timed out waiting for server 408")
        .unwrap();
    let resp_head = String::from_utf8_lossy(&buf[..n]);
    assert!(resp_head.contains("408"), "expected 408, got: {resp_head}");
    handle.shutdown().await;
}
