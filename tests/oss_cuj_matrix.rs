//! OSS-benchmarked zero-mock CUJ and regression suite for `quant-vibe/agent`.
//! Exercises real DLP/secret guards, `omni-policy` Cedar evaluation, MCP JSON-RPC
//! stdio framing, loopback HTTP listeners, bounded adapter I/O, and filesystem state locks.

use quant_agent::adapters::agent_swarm::{build_sanitized_swarm_env, validate_swarm_endpoint};
use quant_agent::adapters::codex::{
    build_sanitized_child_env, find_host_codex_auth_json, CodexCliAdapter,
};
use quant_agent::adapters::mcp_external::McpExternalAdapter;
use quant_agent::adapters::openai::{validate_openai_base_url, OpenAiCompatibleAdapter};
use quant_agent::adapters::{
    parse_adapter_decision_json, AdapterError, CycleContext, DecisionAdapter,
};
use quant_agent::cedar_guard::{authorize_broker_order, authorize_upload_egress};
use quant_agent::config::{AdapterKind, AgentConfig, ExecutionEnv, UploadPolicy};
use quant_agent::crowdsource_report::{request_tlsn_proof_if_configured, TlsNotaryProofRequest};
use quant_agent::decimal::FixedDecimal;
use quant_agent::dlp::{
    mask_sensitive_for_persistence, redact_secrets, redact_url_userinfo, scan_text, DlpScanMode,
    RUNTIME_SECRET_ENV_KEYS,
};
use quant_agent::mcp_server::{handle_jsonrpc_request, read_bounded_mcp_line};
use quant_agent::quantvibe_client::{
    parse_retry_after_secs, validate_upload_target, QuantVibeClient, QuantVibeClientError,
    MAX_RETRY_AFTER_SECS,
};
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderIntent, OrderSide, OrderType, RiskPolicy,
};
use quant_agent::secrets::{SecretKeyName, SecretStore, SecretStoreError};
use quant_agent::state::{
    acquire_exclusive_lock, agent_state_scope, atomic_write_json_0600, path_looks_ephemeral,
    read_json_or_default,
};
use quant_agent::templates::{compute_content_sha256, ParsedTemplate};
use quant_agent::wire::GroundTruthPackProto;
use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

fn minimal_context() -> CycleContext {
    CycleContext {
        run_id: "run-cuj-1".to_string(),
        agent_id: "ag_cuj_1".to_string(),
        template: ParsedTemplate {
            slug: "cuj-tpl".to_string(),
            name: "CUJ".to_string(),
            summary: "CUJ".to_string(),
            category: "value".to_string(),
            version: "1.0.0".to_string(),
            recommended_adapter: AdapterKind::OpenAiCompatible,
            risk_profile: Default::default(),
            required_mcp_tools: vec![],
            body_markdown: "Analyze SPY.".to_string(),
            raw_markdown: "Analyze SPY.".to_string(),
            content_sha256: compute_content_sha256("Analyze SPY."),
        },
        account: AccountSnapshot {
            as_of_utc: "2026-12-05T12:00:00Z".to_string(),
            equity_nav: FixedDecimal::from_str_exact("10000").unwrap(),
            cash: FixedDecimal::from_str_exact("10000").unwrap(),
            buying_power: FixedDecimal::from_str_exact("10000").unwrap(),
            last_equity: FixedDecimal::from_str_exact("10000").unwrap(),
            ..Default::default()
        },
        open_orders: vec![],
        quotes: BTreeMap::new(),
        ground_truth: BTreeMap::<String, GroundTruthPackProto>::new(),
        desk_cards: BTreeMap::new(),
        symbols: vec!["SPY".to_string()],
        benchmark_symbol: "SPY".to_string(),
        risk_policy: RiskPolicy::default(),
        market_session: None,
        permission_summary: None,
        permission_feedback: Vec::new(),
        unprotected_holdings: Vec::new(),
        wash_sale_cooldowns: Vec::new(),
        same_session_closed: Vec::new(),
        watched_symbols: Vec::new(),
        strategy_pool_items: Vec::new(),
        option_chains: BTreeMap::new(),
        news_review: Vec::new(),
        price_review: None,
        market_cycle: None,
        effective_regime_guidance: None,
    }
}

async fn spawn_loopback_http(
    responses: Vec<String>,
) -> (
    String,
    Arc<AtomicUsize>,
    tokio::sync::mpsc::Receiver<String>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let (tx, rx) = tokio::sync::mpsc::channel(responses.len().max(1));
    tokio::spawn(async move {
        for raw_resp in responses {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let n = sock.read(&mut tmp).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let _ = tx.send(String::from_utf8_lossy(&buf).into_owned()).await;
            let _ = sock.write_all(raw_resp.as_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), hits, rx)
}

#[test]
fn dlp_redaction_idempotence_provider_tokens_pem_env_aliases_and_imds_ip() {
    assert!(RUNTIME_SECRET_ENV_KEYS.contains(&"TRADE_GATEWAY_AUTH_TOKEN"));
    assert!(RUNTIME_SECRET_ENV_KEYS.contains(&"QUANT_GATEWAY_AUTH_TOKEN"));

    let imds = scan_text(
        "http://169.254.169.254/latest",
        DlpScanMode::TelemetryPayload,
    );
    assert!(!imds.passed);
    assert!(imds
        .violations
        .iter()
        .any(|v| v.rule_id == "DLP_PRIVATE_IP"));

    let gh_pat = concat!("ghp_", "000011112222333344445555");
    let aws_id = concat!("AKIA", "0000111122223333");
    let pem = concat!(
        "-----BEGIN ",
        "PRIVATE KEY-----\nAAAA0000BBBB1111\n-----END ",
        "PRIVATE KEY-----"
    );
    let sample = format!(
        "token=abc-0000 Authorization: Bearer tok-0000-1111 https://u:pw-0000@example.com/p?api_key=k-0000 {gh_pat} {aws_id} {pem}"
    );
    let r1 = redact_secrets(&sample, &["extra-0000-1111"]);
    for leak in [
        "abc-0000",
        "tok-0000-1111",
        "pw-0000",
        "k-0000",
        gh_pat,
        aws_id,
        "AAAA0000BBBB1111",
    ] {
        assert!(!r1.contains(leak), "leaked `{leak}` in `{r1}`");
    }
    let r2 = redact_secrets(&r1, &["extra-0000-1111"]);
    assert_eq!(r1, r2, "redact_secrets must be strictly idempotent");
    assert!(!r2.contains("]]"), "must not append stray brackets: {r2}");

    let u1 = redact_url_userinfo("https://u:pw-0000@example.com/api?token=sec-0000&ok=1");
    assert!(!u1.contains("pw-0000"));
    assert!(!u1.contains("sec-0000"));
    assert_eq!(redact_url_userinfo(&u1), u1);

    let m1 = mask_sensitive_for_persistence(&sample, &["extra-0000-1111"]);
    assert!(!m1.contains("AAAA0000BBBB1111"));
    assert!(!m1.contains("pw-0000"));
    let m2 = mask_sensitive_for_persistence(&m1, &["extra-0000-1111"]);
    assert_eq!(
        m1, m2,
        "mask_sensitive_for_persistence must be strictly idempotent"
    );

    let parse_err = parse_adapter_decision_json(
        "not json token=secret-0000-9999",
        &minimal_context(),
        "openai_compatible",
    )
    .unwrap_err()
    .to_string();
    assert!(!parse_err.contains("secret-0000-9999"));
}

#[tokio::test]
async fn mcp_server_bounds_stdio_lines_validates_args_clamps_overflow_and_redacts_errors() {
    // Bounded stdio line reader rejects oversized line, drains to newline, and reads next line.
    let stream = format!("{}\n{{\"ok\":true}}\r\n", "a".repeat(128));
    let mut reader = BufReader::new(std::io::Cursor::new(stream.into_bytes()));
    let err = read_bounded_mcp_line(&mut reader, 64).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        read_bounded_mcp_line(&mut reader, 64)
            .await
            .unwrap()
            .as_deref(),
        Some(r#"{"ok":true}"#)
    );
    assert_eq!(read_bounded_mcp_line(&mut reader, 64).await.unwrap(), None);

    let (base, _hits, mut rx) = spawn_loopback_http(vec![
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".to_string(),
        "HTTP/1.1 500 Internal Server Error\r\nContent-Type: text/plain\r\nContent-Length: 24\r\nConnection: close\r\n\r\nfail token=abc-0000-1111".to_string(),
    ])
    .await;
    let client = QuantVibeClient::new_with_policy(&base, None, UploadPolicy::LocalOnly, &[])
        .unwrap()
        .with_retry_config(0, 0);

    // Non-object arguments, blank/control args, and >100 symbols rejected with -32602.
    let too_many: Vec<Value> = (0..101).map(|i| json!(format!("SYM{i}"))).collect();
    for params in [
        json!({"name": "quantvibe_get_quotes", "arguments": "not-an-object"}),
        json!({"name": "quantvibe_get_quotes", "arguments": {"symbols": too_many}}),
        json!({"name": "quantvibe_get_quotes", "arguments": {"symbols": ["NV\nDA"]}}),
        json!({"name": "quantvibe_get_candlestick", "arguments": {"symbol": "   "}}),
        json!({"name": "quantvibe_get_options_chain", "arguments": {"symbol": "SPY", "expiration": "2026\r\n"}}),
        json!({"name": "quantvibe_get_template", "arguments": {"slug": "bad\0slug"}}),
    ] {
        let resp = handle_jsonrpc_request(
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}),
            &client,
        )
        .await
        .unwrap();
        assert_eq!(resp["error"]["code"], -32602, "resp={resp}");
    }

    // Overflowing u64 lookback_days/recent_bars saturate to max bounds (1000/40), never wrap to 5/5.
    let overflow_u64 = (u32::MAX as u64) + 1;
    let ok_resp = handle_jsonrpc_request(
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "quantvibe_get_candlestick",
                "arguments": {"symbol": "SPY", "lookback_days": overflow_u64, "recent_bars": overflow_u64}
            }
        }),
        &client,
    )
    .await
    .unwrap();
    assert_eq!(ok_resp["result"]["isError"], false);
    let raw_req = rx.recv().await.unwrap();
    let first_line = raw_req.lines().next().unwrap_or("");
    assert!(
        first_line.contains("lookback_days=1000"),
        "req={first_line}"
    );
    assert!(first_line.contains("recent_bars=40"), "req={first_line}");

    // Upstream tool error text redacts secrets.
    let err_resp = handle_jsonrpc_request(
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "quantvibe_get_desk_card", "arguments": {"symbol": "NVDA"}}
        }),
        &client,
    )
    .await
    .unwrap();
    assert_eq!(err_resp["result"]["isError"], true);
    let err_text = err_resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        !err_text.contains("abc-0000-1111"),
        "leaked secret: {err_text}"
    );
}

#[tokio::test]
async fn adapters_enforce_url_hygiene_bounded_io_sandbox_symlinks_and_timeouts() {
    assert!(validate_openai_base_url("https://api.example.com:0/v1").is_err());
    assert!(validate_openai_base_url("https://api.example.com/v1\nX: 1").is_err());
    let key_err = OpenAiCompatibleAdapter::new("https://api.example.com/v1", "m1", "k-0000\r\nx")
        .unwrap_err()
        .to_string();
    assert!(!key_err.contains("k-0000"));

    // Oversized LLM response rejected before buffering; 302 refused; 500 error redacts api_key.
    let (base, _hits, _rx) = spawn_loopback_http(vec![
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 99999999\r\nConnection: close\r\n\r\n".to_string(),
        "HTTP/1.1 302 Found\r\nLocation: https://elsewhere.example/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 21\r\nConnection: close\r\n\r\nbad llm-key-0000-1111".to_string(),
    ])
    .await;
    let adapter = OpenAiCompatibleAdapter::new(&base, "m1", "llm-key-0000-1111").unwrap();
    let ctx = minimal_context();
    assert!(matches!(
        adapter.decide(&ctx).await,
        Err(AdapterError::Parse(_))
    ));
    assert!(matches!(
        adapter.decide(&ctx).await,
        Err(AdapterError::HttpStatus { status: 302, .. })
    ));
    match adapter.decide(&ctx).await {
        Err(AdapterError::HttpStatus { status: 500, body }) => {
            assert!(!body.contains("llm-key-0000-1111"), "leaked key: {body}");
        }
        other => panic!("expected 500 HttpStatus, got {other:?}"),
    }

    // McpExternalAdapter caps decision_file at 4 MiB.
    let tmp = tempfile::tempdir().unwrap();
    let big_path = tmp.path().join("huge.json");
    fs::write(&big_path, vec![b' '; 4 * 1024 * 1024 + 16]).unwrap();
    let mcp_adapter = McpExternalAdapter::new("127.0.0.1:1", Some(big_path));
    assert!(matches!(
        mcp_adapter.decide(&ctx).await,
        Err(AdapterError::Parse(_))
    ));

    // Swarm env sanitizer strips tokens/keys and validates local-only endpoints.
    let swarm_env = build_sanitized_swarm_env(&[
        (
            "QUANTVIBE_API_BASE_URL".into(),
            "http://127.0.0.1:8501".into(),
        ),
        ("OPENAI_API_KEY".into(), "sk-00001111222233334444".into()),
        ("TRADE_GATEWAY_TOKEN".into(), "gw-0000-1111".into()),
    ]);
    assert!(swarm_env.contains_key("QUANTVIBE_API_BASE_URL"));
    assert!(!swarm_env.contains_key("OPENAI_API_KEY"));
    assert!(!swarm_env.contains_key("TRADE_GATEWAY_TOKEN"));
    assert!(validate_swarm_endpoint("http://169.254.169.254:80").is_err());

    let child_env = build_sanitized_child_env(&[
        ("PATH".into(), "/usr/bin".into()),
        ("TRADE_GATEWAY_TOKEN".into(), "gw-0000-1111".into()),
        ("ALPACA_SECRET_KEY".into(), "alp-0000-1111".into()),
    ]);
    assert_eq!(child_env, vec![("PATH".into(), "/usr/bin".into())]);

    #[cfg(unix)]
    {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let real_dir = tmp.path().join("real_codex");
        fs::create_dir_all(&real_dir).unwrap();
        let real_auth = real_dir.join("auth.json");
        fs::write(&real_auth, b"{\"ok\":true}").unwrap();

        let sym_home = tmp.path().join("sym_home");
        fs::create_dir_all(&sym_home).unwrap();
        symlink(&real_dir, sym_home.join(".codex")).unwrap();
        assert_eq!(find_host_codex_auth_json(sym_home.to_str()), None);

        let reg_home = tmp.path().join("reg_home");
        fs::create_dir_all(reg_home.join(".codex")).unwrap();
        symlink(&real_auth, reg_home.join(".codex").join("auth.json")).unwrap();
        assert_eq!(find_host_codex_auth_json(reg_home.to_str()), None);
        fs::remove_file(reg_home.join(".codex").join("auth.json")).unwrap();
        fs::write(reg_home.join(".codex").join("auth.json"), b"").unwrap();
        assert_eq!(find_host_codex_auth_json(reg_home.to_str()), None);
        fs::write(reg_home.join(".codex").join("auth.json"), b"{\"ok\":true}").unwrap();
        assert!(find_host_codex_auth_json(reg_home.to_str()).is_some());

        // Bounded child stdout (>8 MiB) fails closed; child timeout aborts and kills process.
        let flood_bin = tmp.path().join("flood.sh");
        fs::write(
            &flood_bin,
            "#!/bin/sh\ncat >/dev/null\ndd if=/dev/zero bs=1048576 count=9 2>/dev/null\n",
        )
        .unwrap();
        fs::set_permissions(&flood_bin, fs::Permissions::from_mode(0o700)).unwrap();
        let flood = CodexCliAdapter::new(Some(flood_bin.to_string_lossy().into_owned()), None)
            .without_mcp()
            .with_timeout(Duration::from_secs(10));
        assert!(matches!(
            flood.decide(&ctx).await,
            Err(AdapterError::Parse(_))
        ));

        let slow_bin = tmp.path().join("slow.sh");
        fs::write(&slow_bin, "#!/bin/sh\ncat >/dev/null\nexec sleep 30\n").unwrap();
        fs::set_permissions(&slow_bin, fs::Permissions::from_mode(0o700)).unwrap();
        let slow = CodexCliAdapter::new(Some(slow_bin.to_string_lossy().into_owned()), None)
            .without_mcp()
            .with_timeout(Duration::from_millis(120));
        assert!(matches!(
            slow.decide(&ctx).await,
            Err(AdapterError::Timeout(_))
        ));
    }
}

#[tokio::test]
async fn cedar_upload_targets_retries_tlsn_and_state_locks_fail_closed() {
    // Unpriced non-risk-reducing market order must fail closed when max_order_notional_usd is set.
    let mut cfg = AgentConfig {
        agent_id: "agent-cuj".to_string(),
        execution_env: ExecutionEnv::Paper,
        alpaca_paper: true,
        manage_only_configured_symbols: true,
        symbols: vec!["AAPL".to_string()],
        ..AgentConfig::default()
    };
    cfg.risk_overrides.max_order_notional_usd = Some(500.0);
    let mkt = OrderIntent {
        client_order_id: "cid-mkt".to_string(),
        symbol: "AAPL".to_string(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        order_type: OrderType::Market,
        quantity: FixedDecimal::from_i64(100).unwrap(),
        limit_price: None,
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".to_string()),
        order_class: None,
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "unpriced market check".to_string(),
    };
    assert!(authorize_broker_order(&cfg, &mkt, None, false, false, true).is_err());
    assert!(authorize_broker_order(&cfg, &mkt, None, false, true, true).is_ok());

    for bad_cap in [f64::NAN, f64::INFINITY, -10.0, 0.0] {
        cfg.risk_overrides.max_order_notional_usd = Some(bad_cap);
        assert!(authorize_broker_order(
            &cfg,
            &mkt,
            Some(FixedDecimal::from_i64(1).unwrap()),
            false,
            false,
            true
        )
        .is_err());
    }
    assert!(authorize_upload_egress("a1", "api.example.com", &[]).is_err());

    // Upload target rejects port 0, control chars, and bare wildcard "*.".
    assert!(
        validate_upload_target("https://api.example.com:0", UploadPolicy::Allowlist, &[]).is_err()
    );
    assert!(validate_upload_target("http://127.0.0.1:0", UploadPolicy::LocalOnly, &[]).is_err());
    assert!(
        validate_upload_target("https://api.example.com/a\nb", UploadPolicy::Allowlist, &[])
            .is_err()
    );
    assert!(validate_upload_target(
        "https://evil.example",
        UploadPolicy::Allowlist,
        &["*.".to_string()]
    )
    .is_err());
    assert!(validate_upload_target(
        "https://api.example.com",
        UploadPolicy::Allowlist,
        &["*.example.com".to_string()]
    )
    .is_ok());

    // Retry config usize::MAX does not overflow; 400 and excessive Retry-After return after 1 hit.
    let mut hdrs = HeaderMap::new();
    hdrs.insert(RETRY_AFTER, HeaderValue::from_static("999"));
    assert_eq!(parse_retry_after_secs(&hdrs), Some(999));
    const { assert!(999 > MAX_RETRY_AFTER_SECS) };
    let (base, hits, _rx) = spawn_loopback_http(vec![
        "HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad".to_string(),
        "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 999\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow".to_string(),
    ])
    .await;
    let client = QuantVibeClient::new_with_policy(&base, None, UploadPolicy::LocalOnly, &[])
        .unwrap()
        .with_retry_config(usize::MAX, 0);
    assert!(matches!(
        client.get_quotes(&["SPY".to_string()]).await,
        Err(QuantVibeClientError::HttpStatus { status: 400, .. })
    ));
    assert!(matches!(
        client.get_quotes(&["SPY".to_string()]).await,
        Err(QuantVibeClientError::HttpStatus { status: 429, .. })
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 2);

    // TLSNotary prover URL rejects non-http(s) schemes even on localhost, port 0, query, control chars.
    let tlsn_req = TlsNotaryProofRequest {
        agent_id: "a1".into(),
        lease_id: "l1".into(),
        provider_host: "api.example.com".into(),
        model_id: "m1".into(),
        prompt_digest_sha256: "a".repeat(64),
        pack_digest_sha256: "b".repeat(64),
        response_sha256: "c".repeat(64),
        nonce: "n1".into(),
    };
    assert!(request_tlsn_proof_if_configured(None, &tlsn_req)
        .await
        .unwrap()
        .is_none());
    let file_localhost = concat!("file", "://localhost/etc/passwd");
    for bad in [
        file_localhost,
        "ftp://127.0.0.1/",
        "https://prover.example.com:0",
        "https://prover.example.com?q=1",
        "https://prover.example.com/a\nb",
    ] {
        assert!(
            request_tlsn_proof_if_configured(Some(bad), &tlsn_req)
                .await
                .is_err(),
            "expected TLSN URL reject for {bad:?}"
        );
    }

    // SecretStore broker rejection + write-only isolation + deterministic state scope & lock timeout.
    assert!(matches!(
        SecretKeyName::parse("IBKR_API_KEY"),
        Err(SecretStoreError::BrokerSecretDisallowed(_))
    ));
    assert!(matches!(
        SecretKeyName::parse("ROBINHOOD_TOKEN"),
        Err(SecretStoreError::BrokerSecretDisallowed(_))
    ));
    assert_ne!(
        agent_state_scope("../a", ExecutionEnv::Paper),
        agent_state_scope("..\\a", ExecutionEnv::Paper)
    );
    assert!(!agent_state_scope("../a", ExecutionEnv::Paper).contains('/'));
    assert!(path_looks_ephemeral(std::path::Path::new("./rel.json")));
    assert!(path_looks_ephemeral(std::path::Path::new(
        "/var/tmp/x.json"
    )));

    let tmp = tempfile::tempdir().unwrap();
    let state_file = tmp.path().join("state.json");
    let _guard = acquire_exclusive_lock(&state_file, Duration::from_millis(50)).unwrap();
    let lock_err = acquire_exclusive_lock(&state_file, Duration::from_millis(25)).unwrap_err();
    assert_eq!(lock_err.kind(), std::io::ErrorKind::TimedOut);
    drop(_guard);

    atomic_write_json_0600(&state_file, &json!({"k": "v"})).unwrap();
    let loaded: Value = read_json_or_default(&state_file).unwrap();
    assert_eq!(loaded, json!({"k": "v"}));

    let store = SecretStore::new(tmp.path().join("sec.json"));
    store
        .save_secret(SecretKeyName::QuantvibeSwarmToken, "sw-0000-1111")
        .unwrap();
    assert!(!format!("{:?}", store.status_all()).contains("1111"));
}
