//! Zero-mock unit & security tests for dataset validation, causal MCP firewall,
//! mandate isolation, loopback HTTP MCP server, AI client guards, brackets, and baseline binding.

use crate::ai_client::{build_hardened_openai_client, validate_api_key, AiClientConfig};
use crate::artifacts::{compute_dispersion, verify_baseline_binding};
use crate::controlled_mcp::ControlledMcpServer;
use crate::dataset::{parse_weekday_date, DatasetPack};
use crate::fs_safe::{format_sha256_manifest, sha256_hex};
use crate::mcp_http::{default_loopback_ip, start_loopback_http_server};
use crate::portfolio::{
    check_intraday_bracket_exit, check_opening_gap_bracket_exit, resolve_template, HeldPosition,
};
use quant_agent::mandate::Mandate;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

/// Helper that constructs a real, checksummed Controlled Historical Dataset Pack on disk with
/// distinct historical vs future prices so tests can mathematically prove causal isolation.
pub fn write_real_frozen_dataset(root: &Path, include_bad_value_card: bool) {
    fs::create_dir_all(root.join("bars")).unwrap();
    fs::create_dir_all(root.join("snapshots")).unwrap();

    let manifest = json!({
        "schema_version": "controlled-mcp-dataset-v1",
        "dataset_id": "test-controlled-2026-q1",
        "benchmark_symbol": "SPY",
        "benchmark_return_basis": "total_return",
        "evaluation_mode": "predeclared_out_of_sample",
        "predeclared_at": "2026-01-01",
        "registration_ref": "reg-test-2026-01-01",
        "source_id": "frozen-controlled-test-pack",
        "verification_ref": "sha256:frozen-test-ref",
        "cost_model_ref": "10bps-one-side-v1",
        "cost_schedule": {
            "commission_bps": 2.0,
            "half_spread_bps": 5.0,
            "slippage_bps": 3.0
        },
        "as_of_cutoff_et": "16:00:00",
        "universe": ["AAPL", "MSFT"],
        "anchor_session": "2026-01-05",
        "sessions": ["2026-01-06", "2026-01-07"]
    });

    let spy = json!([
        { "date": "2026-01-05", "open": 500.0, "close": 500.0, "total_return": 0.000 },
        { "date": "2026-01-06", "open": 500.0, "close": 505.0, "total_return": 0.010 },
        { "date": "2026-01-07", "open": 505.0, "close": 510.05, "total_return": 0.010 }
    ]);

    // AAPL: 2026-01-05 close=100; 2026-01-06 open=100, close=104; 2026-01-07 open=104, close=108.
    // Also includes 2026-01-08 future bar at $999.0 to prove causal firewall NEVER leaks future bars!
    let aapl_bars = json!([
        { "date": "2026-01-02", "open": 98.0, "high": 99.5, "low": 97.5, "close": 99.0, "volume": 1_000_000.0 },
        { "date": "2026-01-05", "open": 99.0, "high": 101.0, "low": 98.5, "close": 100.0, "volume": 1_200_000.0, "bid": 99.95, "ask": 100.05 },
        { "date": "2026-01-06", "open": 100.0, "high": 105.0, "low": 99.5, "close": 104.0, "volume": 1_500_000.0, "bid": 103.95, "ask": 104.05 },
        { "date": "2026-01-07", "open": 104.0, "high": 109.0, "low": 103.5, "close": 108.0, "volume": 1_600_000.0, "bid": 107.95, "ask": 108.05 },
        { "date": "2026-01-08", "open": 999.0, "high": 1000.0, "low": 998.0, "close": 999.5, "volume": 9_999_999.0 }
    ]);

    let msft_bars = json!([
        { "date": "2026-01-02", "open": 398.0, "high": 401.0, "low": 397.0, "close": 399.0, "volume": 900_000.0 },
        { "date": "2026-01-05", "open": 399.0, "high": 402.0, "low": 398.0, "close": 400.0, "volume": 950_000.0, "bid": 399.80, "ask": 400.20 },
        { "date": "2026-01-06", "open": 400.0, "high": 404.0, "low": 399.0, "close": 402.0, "volume": 980_000.0, "bid": 401.80, "ask": 402.20 },
        { "date": "2026-01-07", "open": 402.0, "high": 405.0, "low": 401.0, "close": 404.0, "volume": 990_000.0, "bid": 403.80, "ask": 404.20 }
    ]);

    let aapl_desk_card = if include_bad_value_card {
        json!({
            "vos_1": {
                "symbol": "AAPL",
                "model": "vos_1",
                "verdict": "AVOID",
                "vetoes": ["excessive_valuation"],
                "margin_of_safety_pct": -5.0
            },
            "tos_1": { "setup": "should_be_stripped_for_long_term" }
        })
    } else {
        json!({
            "vos_1": {
                "symbol": "AAPL",
                "model": "vos_1",
                "verdict": "BUY",
                "vetoes": [],
                "margin_of_safety_pct": 18.5,
                "fair_value_base": 122.7,
                "future_prediction": 999.0
            },
            "tos_1": { "setup": "should_be_stripped_for_long_term" }
        })
    };

    let snap_05 = json!({
        "as_of_session": "2026-01-05",
        "as_of_utc": "2026-01-05T21:00:00Z",
        "quotes": {
            "AAPL": { "symbol": "AAPL", "last_price": 100.0, "bid": 99.95, "ask": 100.05, "volume": 1_200_000.0, "as_of_utc": "2026-01-05T21:00:00Z" },
            "MSFT": { "symbol": "MSFT", "last_price": 400.0, "bid": 399.80, "ask": 400.20, "volume": 950_000.0, "as_of_utc": "2026-01-05T21:00:00Z" }
        },
        "ground_truth": {
            "AAPL": {
                "snapshot_id": "gt-aapl-2026-01-05",
                "symbol": "AAPL",
                "as_of_utc": "2026-01-05T21:00:00Z",
                "snapshot_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "spot_price": "100.0",
                "numeric_ground_truth": {
                    "spot_price": 100.0,
                    "rsi_14": 54.0,
                    "roic_5y_median": 28.5,
                    "margin_of_safety_pct": 18.5,
                    "future_prediction": 999.0
                },
                "decision_card_json": aapl_desk_card.to_string(),
                "expires_at_utc": "2026-01-06T21:00:00Z"
            },
            "MSFT": {
                "snapshot_id": "gt-msft-2026-01-05",
                "symbol": "MSFT",
                "as_of_utc": "2026-01-05T21:00:00Z",
                "snapshot_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "spot_price": "400.0",
                "numeric_ground_truth": { "spot_price": 400.0, "rsi_14": 51.0 },
                "decision_card_json": "",
                "expires_at_utc": "2026-01-06T21:00:00Z"
            }
        },
        "desk_cards": { "AAPL": aapl_desk_card },
        "tactical_cards": {
            "AAPL": {
                "tos_1": {
                    "symbol": "AAPL",
                    "model": "tos_1",
                    "setup": "breakout_base",
                    "relative_strength": 88.0,
                    "margin_of_safety_pct": 18.5,
                    "future_prediction": 999.0
                },
                "vos_1": { "fair_value_base": 122.7 }
            }
        },
        "opportunities": [
            {
                "symbol": "AAPL",
                "category": "tech",
                "score": 91.2,
                "future_prediction": 999.0,
                "margin_of_safety_pct": 18.5
            }
        ],
        "options_chains": {
            "AAPL": {
                "as_of_date": "2026-01-05",
                "contracts": [
                    { "occ_symbol": "AAPL260220C00105000", "expiration": "2026-02-20", "strike": 105.0, "mark": 2.40 }
                ]
            }
        },
        "watchlist": ["AAPL", "MSFT"],
        "focus_categories": ["tech"],
        "news": [
            {
                "source_ref": "news-2026-01-05-001",
                "headline": "AAPL announces supply-chain efficiency update",
                "symbols": ["AAPL"],
                "available_at_utc": "2026-01-05T15:30:00Z"
            }
        ]
    });

    let snap_06 = json!({
        "as_of_session": "2026-01-06",
        "as_of_utc": "2026-01-06T21:00:00Z",
        "quotes": {
            "AAPL": { "symbol": "AAPL", "last_price": 104.0, "bid": 103.95, "ask": 104.05, "volume": 1_500_000.0, "as_of_utc": "2026-01-06T21:00:00Z" },
            "MSFT": { "symbol": "MSFT", "last_price": 402.0, "bid": 401.80, "ask": 402.20, "volume": 980_000.0, "as_of_utc": "2026-01-06T21:00:00Z" }
        },
        "ground_truth": {
            "AAPL": {
                "snapshot_id": "gt-aapl-2026-01-06",
                "symbol": "AAPL",
                "as_of_utc": "2026-01-06T21:00:00Z",
                "snapshot_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "spot_price": "104.0",
                "numeric_ground_truth": { "spot_price": 104.0, "rsi_14": 60.0 },
                "decision_card_json": "",
                "expires_at_utc": "2026-01-07T21:00:00Z"
            }
        },
        "desk_cards": {
            "AAPL": { "symbol": "AAPL", "model": "vos_1", "verdict": "HOLD", "vetoes": [], "margin_of_safety_pct": 12.0 }
        },
        "tactical_cards": {
            "AAPL": { "symbol": "AAPL", "model": "tos_1", "setup": "trend_hold" }
        },
        "opportunities": [],
        "options_chains": {},
        "watchlist": ["AAPL", "MSFT"],
        "focus_categories": ["tech"],
        "news": [
            {
                "source_ref": "news-2026-01-06-future",
                "headline": "FUTURE_SECRET_NEWS_2026_01_06",
                "symbols": ["AAPL"],
                "available_at_utc": "2026-01-06T18:00:00Z"
            }
        ]
    });

    let files = [
        ("manifest.json", manifest),
        ("spy.json", spy),
        ("bars/AAPL.json", aapl_bars),
        ("bars/MSFT.json", msft_bars),
        ("snapshots/2026-01-05.json", snap_05),
        ("snapshots/2026-01-06.json", snap_06),
    ];
    let mut hashes = BTreeMap::new();
    for (rel, val) in files {
        let bytes = serde_json::to_vec_pretty(&val).unwrap();
        fs::write(root.join(rel), &bytes).unwrap();
        hashes.insert(rel.to_owned(), sha256_hex(&bytes));
    }
    fs::write(root.join("inputs.sha256"), format_sha256_manifest(&hashes)).unwrap();
}

#[test]
fn dataset_pack_validates_and_rejects_tampering_unlisted_files_symlinks_and_future_news() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);

    let pack = DatasetPack::load(dir.path()).unwrap();
    assert_eq!(pack.session_dates.len(), 2);
    assert_eq!(pack.causal_pairs().len(), 2);
    assert_eq!(pack.validation_summary().one_side_friction_bps, 10.0);

    // 1. Unlisted extra file fails closed.
    fs::write(dir.path().join("extra.json"), b"{}").unwrap();
    assert!(DatasetPack::load(dir.path()).is_err());
    fs::remove_file(dir.path().join("extra.json")).unwrap();

    // 2. Single-byte tamper in bar file fails SHA-256 check.
    let orig_bar = fs::read(dir.path().join("bars/AAPL.json")).unwrap();
    let mut tampered = orig_bar.clone();
    tampered.push(b' ');
    fs::write(dir.path().join("bars/AAPL.json"), &tampered).unwrap();
    assert!(DatasetPack::load(dir.path()).is_err());
    fs::write(dir.path().join("bars/AAPL.json"), &orig_bar).unwrap();
    assert!(DatasetPack::load(dir.path()).is_ok());

    // 3. Symlink inside dataset fails closed.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path().join("spy.json"), dir.path().join("link.json"))
            .unwrap();
        assert!(DatasetPack::load(dir.path()).is_err());
        fs::remove_file(dir.path().join("link.json")).unwrap();
    }

    // 4. Future-dated news inside 2026-01-05 snapshot (even with updated checksum!) fails causal check.
    let snap_path = dir.path().join("snapshots/2026-01-05.json");
    let mut snap: Value = serde_json::from_slice(&fs::read(&snap_path).unwrap()).unwrap();
    snap["news"][0]["available_at_utc"] = json!("2026-01-06T00:00:01Z");
    let new_bytes = serde_json::to_vec_pretty(&snap).unwrap();
    fs::write(&snap_path, &new_bytes).unwrap();
    rewrite_inputs_manifest(dir.path());
    let err = DatasetPack::load(dir.path()).unwrap_err().to_string();
    assert!(err.contains("causal violation"), "unexpected error: {err}");
}

fn rewrite_inputs_manifest(root: &Path) {
    let mut hashes = BTreeMap::new();
    for rel in [
        "bars/AAPL.json",
        "bars/MSFT.json",
        "manifest.json",
        "snapshots/2026-01-05.json",
        "snapshots/2026-01-06.json",
        "spy.json",
    ] {
        let bytes = fs::read(root.join(rel)).unwrap();
        hashes.insert(rel.to_owned(), sha256_hex(&bytes));
    }
    fs::write(root.join("inputs.sha256"), format_sha256_manifest(&hashes)).unwrap();
}

#[test]
fn controlled_mcp_enforces_strict_causal_firewall_and_mandate_isolation() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let as_of = parse_weekday_date("2026-01-05", "test").unwrap();

    // ShortTerm desk
    let st_tpl = resolve_template("system-short-term-alpha").unwrap();
    let st_mcp = ControlledMcpServer::new(
        Arc::clone(&pack),
        Mandate::ShortTerm,
        st_tpl,
        "test-st",
        as_of,
    )
    .unwrap();

    // Candlestick must NOT see 2026-01-06, 2026-01-07, or 2026-01-08 ($999)!
    let candle = st_mcp.dispatch_tool_call("quantvibe_get_candlestick", json!({"symbol": "AAPL"}));
    assert!(!candle.is_error);
    assert!(!candle.content_text.contains("2026-01-06"));
    assert!(!candle.content_text.contains("2026-01-08"));
    assert!(!candle.content_text.contains("999"));
    assert!(candle.content_text.contains("2026-01-05"));

    // Ground truth must NOT see 2026-01-06 news, future_prediction, or LongTerm valuation keys.
    let gt = st_mcp.dispatch_tool_call("quantvibe_get_ground_truth", json!({"symbol": "AAPL"}));
    assert!(!gt.is_error);
    assert!(!gt.content_text.contains("FUTURE_SECRET_NEWS_2026_01_06"));
    assert!(!gt.content_text.contains("future_prediction"));
    assert!(!gt.content_text.contains("margin_of_safety_pct"));

    // Tactical card strips vos_1 & future_prediction.
    let tc = st_mcp.dispatch_tool_call("quantvibe_get_tactical_card", json!({"symbol": "AAPL"}));
    assert!(!tc.is_error);
    assert!(!tc.content_text.contains("vos_1"));
    assert!(!tc.content_text.contains("future_prediction"));

    // ShortTerm CANNOT call quantvibe_get_desk_card or arbitrary execution/web tools.
    let denied_desk =
        st_mcp.dispatch_tool_call("quantvibe_get_desk_card", json!({"symbol": "AAPL"}));
    assert!(denied_desk.is_error);
    let denied_web = st_mcp.dispatch_tool_call("web_search", json!({"query": "AAPL"}));
    assert!(denied_web.is_error);
    let denied_exec = st_mcp.dispatch_tool_call("submit_order", json!({"symbol": "AAPL"}));
    assert!(denied_exec.is_error);

    // Template pinning: denies other template slugs.
    let denied_tpl = st_mcp.dispatch_tool_call(
        "quantvibe_get_template",
        json!({"slug": "long-term-player"}),
    );
    assert!(denied_tpl.is_error);
    let ok_tpl = st_mcp.dispatch_tool_call(
        "quantvibe_get_template",
        json!({"slug": "short-term-alpha"}),
    );
    assert!(!ok_tpl.is_error);

    // LongTerm desk cannot call tactical/candlestick/options tools, and strips tos_1/future_prediction.
    let lt_tpl = resolve_template("system-long-term-player").unwrap();
    let lt_mcp = ControlledMcpServer::new(
        Arc::clone(&pack),
        Mandate::LongTerm,
        lt_tpl,
        "test-lt",
        as_of,
    )
    .unwrap();
    for forbidden in [
        "quantvibe_get_tactical_card",
        "quantvibe_get_candlestick",
        "quantvibe_get_options_chain",
    ] {
        let resp = lt_mcp.handle_jsonrpc(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": forbidden, "arguments": { "symbol": "AAPL" } }
        }));
        assert_eq!(resp.unwrap()["error"]["code"], json!(-32601));
    }
    let dc = lt_mcp.dispatch_tool_call("quantvibe_get_desk_card", json!({"symbol": "AAPL"}));
    assert!(!dc.is_error);
    assert!(dc.content_text.contains("margin_of_safety_pct"));
    assert!(!dc.content_text.contains("tos_1"));
    assert!(!dc.content_text.contains("future_prediction"));
}

#[tokio::test]
async fn loopback_http_mcp_server_enforces_auth_jsonrpc_and_rejects_non_loopback() {
    let dir = TempDir::new().unwrap();
    write_real_frozen_dataset(dir.path(), false);
    let pack = Arc::new(DatasetPack::load(dir.path()).unwrap());
    let tpl = resolve_template("system-short-term-alpha").unwrap();
    let mcp = Arc::new(
        ControlledMcpServer::new(
            pack,
            Mandate::ShortTerm,
            tpl,
            "http-test",
            parse_weekday_date("2026-01-05", "test").unwrap(),
        )
        .unwrap(),
    );

    // Non-loopback bind MUST fail closed.
    assert!(start_loopback_http_server(
        Arc::clone(&mcp),
        IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        0,
        "canary-mcp-token-123".to_owned(),
    )
    .await
    .is_err());

    let handle = start_loopback_http_server(
        Arc::clone(&mcp),
        default_loopback_ip(),
        0,
        "canary-mcp-token-123".to_owned(),
    )
    .await
    .unwrap();

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let health_url = format!("http://{}/healthz", handle.bind_addr);
    let health: Value = client
        .get(&health_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["ok"], json!(true));
    assert_eq!(health["as_of_session"], json!("2026-01-05"));

    // Missing auth -> 401.
    let unauth = client
        .post(&handle.mcp_url)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Valid auth -> tools/list returns strictly 9 ShortTerm tools (no quantvibe_get_desk_card).
    let list_resp: Value = client
        .post(&handle.mcp_url)
        .header("Authorization", "Bearer canary-mcp-token-123")
        .json(&json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tools = list_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 9);
    assert!(!tools.iter().any(|t| t["name"] == "quantvibe_get_desk_card"));

    // Valid auth -> tools/call quantvibe_get_quotes returns 2026-01-05 quote.
    let call_resp: Value = client
        .post(&handle.mcp_url)
        .header("Authorization", "Bearer canary-mcp-token-123")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "quantvibe_get_quotes", "arguments": { "symbols": ["AAPL"] } }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(call_resp["result"]["isError"], json!(false));
    assert!(call_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("100.0"));
    assert_eq!(mcp.snapshot_trace().len(), 1);

    handle.shutdown().await;
}

#[tokio::test]
async fn ai_client_fails_closed_on_missing_key_plaintext_remote_and_private_ip() {
    assert!(validate_api_key("").is_err());
    assert!(validate_api_key("   ").is_err());
    assert!(validate_api_key("bad\nkey").is_err());

    let mk_cfg = |base: &str| AiClientConfig {
        base_url: base.to_owned(),
        model: "gpt-4.1-mini".to_owned(),
        api_key: "canary-key-value".to_owned(),
        temperature: Some(0.0),
        seed: Some(7),
        max_tool_rounds: 4,
        timeout_secs: 30,
    };

    // Plaintext remote HTTP rejected.
    assert!(
        build_hardened_openai_client(&mk_cfg("http://api.example.com/v1"))
            .await
            .is_err()
    );
    // Metadata / private remote IP rejected.
    assert!(
        build_hardened_openai_client(&mk_cfg("https://169.254.169.254/v1"))
            .await
            .is_err()
    );
    assert!(build_hardened_openai_client(&mk_cfg("https://10.0.0.5/v1"))
        .await
        .is_err());
    // Loopback allowed for local gateway / E2E tests.
    let (_client, ep) = build_hardened_openai_client(&mk_cfg("http://127.0.0.1:18080/v1"))
        .await
        .unwrap();
    assert_eq!(ep, "http://127.0.0.1:18080/v1/chat/completions");
}

#[test]
fn frozen_baseline_binding_matches_committed_baseline_and_rejects_mismatch() {
    let baseline_path = Path::new("docs/studies/baselines/baseline-2026-12-23.json");
    for (mandate, slug) in [
        (Mandate::ShortTerm, "system-short-term-alpha"),
        (Mandate::LongTerm, "system-long-term-player"),
    ] {
        // Preserve the exact inputs from the commit recorded in the baseline.
        let path = format!("examples/ai_benchmark/fixtures/2026-12-23/{slug}.md");
        let tpl = resolve_template(&path).unwrap();
        assert_eq!(tpl.slug, slug);
        let binding = verify_baseline_binding(baseline_path, mandate, &tpl).unwrap();
        assert!(binding.verified_match);
        assert_eq!(binding.baseline_id, "baseline-2026-12-23");

        if mandate == Mandate::ShortTerm {
            let current = resolve_template(slug).unwrap();
            assert_ne!(current.content_sha256, tpl.content_sha256);
            assert!(verify_baseline_binding(baseline_path, mandate, &current).is_err());
        }
        let mut modified = tpl.clone();
        modified.content_sha256 = "0".repeat(64);
        assert!(verify_baseline_binding(baseline_path, mandate, &modified).is_err());
    }
}

#[test]
fn bracket_exits_prioritize_stop_conservatively_and_dispersion_is_exact() {
    let pos = HeldPosition {
        quantity: 10.0,
        avg_cost: 100.0,
        stop_loss_price: Some(95.0),
        take_profit_price: Some(110.0),
    };
    // Both stop and target hit in same bar -> conservative stop-loss wins.
    assert_eq!(
        check_intraday_bracket_exit(&pos, 100.0, 115.0, 90.0),
        Some((95.0, "bracket_stop_loss"))
    );
    // Carried lot gaps down below stop -> fills at open (90.0), not optimistic stop (95.0).
    assert_eq!(
        check_opening_gap_bracket_exit(&pos, 90.0),
        Some((90.0, "bracket_stop_loss_gap_open"))
    );
    // Carried lot gaps down below stop with bar high < stop -> fills at open (90.0), never above high.
    assert_eq!(
        check_intraday_bracket_exit(&pos, 90.0, 92.0, 88.0),
        Some((90.0, "bracket_stop_loss_gap_open"))
    );

    let disp = compute_dispersion(&[1.0, 3.0, 5.0, 7.0]).unwrap();
    assert_eq!(disp.min, 1.0);
    assert_eq!(disp.median, 4.0);
    assert_eq!(disp.mean, 4.0);
    assert_eq!(disp.max, 7.0);
    // Sample variance with Bessel's correction: ((9 + 1 + 1 + 9) / (4 - 1)) = 20 / 3.
    assert!((disp.std_dev - (20.0_f64 / 3.0).sqrt()).abs() < 1e-12);

    let single = compute_dispersion(&[4.5]).unwrap();
    assert_eq!(single.std_dev, 0.0);
    assert_eq!(single.mean, 4.5);
    assert_eq!(single.median, 4.5);

    let pair = compute_dispersion(&[2.0, 6.0]).unwrap();
    assert!((pair.std_dev - 8.0_f64.sqrt()).abs() < 1e-12);
}
