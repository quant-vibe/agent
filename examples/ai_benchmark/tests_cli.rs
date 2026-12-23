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

    // 3. End-to-end run-paired via run_cli with matching frozen baseline fingerprint + agreeing trials.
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
    let paired_out = out_parent.path().join("cli-paired-ok");
    let after_src = "a".repeat(64);
    let ok_paired = Cli::try_parse_from([
        "ai_benchmark",
        "run-paired",
        "--dataset",
        ds,
        "--desk",
        "short-term-alpha",
        "--after-template",
        "system-short-term-alpha",
        "--baseline-file",
        "docs/studies/baselines/baseline-2026-12-23.json",
        "--before-source",
        "698382d30c264c6d6ef5a342f206ff9a0297f78f531d468622f76e31a6a88f01",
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
        "--trials",
        "2",
        "--out-dir",
        paired_out.to_str().unwrap(),
        "--json",
    ])
    .unwrap();
    run_cli(ok_paired).await.unwrap();
    std::env::remove_var(env_name);
    srv.shutdown().await;

    assert!(paired_out.join("study.json").is_file());
    assert!(paired_out.join("execution.json").is_file());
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
