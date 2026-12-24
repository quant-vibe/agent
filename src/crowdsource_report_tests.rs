use super::*;
use crate::approvals::ApprovalQueue;
use crate::cli::{Cli, Commands};
use crate::config::{AgentConfig, UploadPolicy};
use crate::secrets::SecretStore;
use crate::ui::{spawn_ui_server, UiControlState};
use crate::ui_config::{PromptMode, UiHistoryStore, UiOverridesStore};
use async_trait::async_trait;
use bytes::Bytes;
use clap::Parser;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use url::Url;

type RecordedReq = (String, String, HashMap<String, String>, String);

async fn spawn_loopback_http<F>(handler: F) -> (String, Arc<Mutex<Vec<RecordedReq>>>)
where
    F: Fn(String, String, &HashMap<String, String>, String) -> (StatusCode, Value)
        + Send
        + Sync
        + 'static,
{
    let log = Arc::new(Mutex::new(Vec::new()));
    let log_c = Arc::clone(&log);
    let handler = Arc::new(handler);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let log_r = Arc::clone(&log_c);
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let log_i = Arc::clone(&log_r);
                    let h_i = Arc::clone(&h);
                    async move {
                        let method = req.method().as_str().to_owned();
                        let pq = req
                            .uri()
                            .path_and_query()
                            .map(|v| v.as_str().to_owned())
                            .unwrap_or_default();
                        let mut hdrs = HashMap::new();
                        for (k, v) in req.headers() {
                            if let Ok(s) = v.to_str() {
                                hdrs.insert(k.as_str().to_ascii_lowercase(), s.to_owned());
                            }
                        }
                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        let body = String::from_utf8_lossy(&body_bytes).into_owned();
                        log_i
                            .lock()
                            .unwrap()
                            .push((method.clone(), pq.clone(), hdrs.clone(), body.clone()));
                        let (status, payload) = h_i(method, pq, &hdrs, body);
                        Ok::<_, hyper::Error>(
                            Response::builder()
                                .status(status)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(serde_json::to_vec(&payload).unwrap())))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });
    (format!("http://{addr}"), log)
}

struct CountingBackend {
    calls: Arc<AtomicUsize>,
    output: TickerResearchOutput,
}

#[async_trait]
impl TickerResearchBackend for CountingBackend {
    async fn research(&self, _input: &TickerResearchInput) -> Result<TickerResearchOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.output.clone())
    }
}

fn sample_output(stance: &str, headline: &str) -> TickerResearchOutput {
    let mut cited = BTreeMap::new();
    cited.insert("spot_price".to_owned(), 135.50);
    cited.insert("pe_ratio".to_owned(), 42.10);
    TickerResearchOutput {
        stance: stance.to_owned(),
        confidence: 0.82,
        headline_en: headline.to_owned(),
        headline_zh: format!("{headline} (ZH)"),
        report_markdown_en: format!("# NVDA\n\n{headline}"),
        report_markdown_zh: format!("# NVDA\n\n{headline} (ZH)"),
        cited_metrics: cited,
        sources: vec![ReportSource {
            url: "https://example.com/nvda-filing".to_owned(),
            title: "Example Filing".to_owned(),
            publisher: Some("Example".to_owned()),
            published_at_utc: Some("2026-12-13T00:00:00Z".to_owned()),
        }],
        key_claims: vec![KeyClaim {
            claim_id: "c1".to_owned(),
            statement: "NVDA trades at 135.50".to_owned(),
            metric_key: Some("spot_price".to_owned()),
            claimed_value: Some(135.50),
            source_url: Some("https://example.com/nvda-filing".to_owned()),
        }],
    }
}

fn sample_cached_report(symbol: &str, stance: &str) -> CachedTickerReport {
    let mut cited = BTreeMap::new();
    cited.insert("spot_price".to_owned(), 135.50);
    CachedTickerReport {
        symbol: symbol.to_owned(),
        cadence: "daily".to_owned(),
        report_date: "2026-12-13".to_owned(),
        stance: stance.to_owned(),
        confidence: 0.80,
        headline_en: format!("{symbol} consensus {stance}"),
        headline_zh: format!("{symbol} 共识"),
        report_markdown_en: format!("# {symbol}"),
        report_markdown_zh: format!("# {symbol}"),
        cited_metrics: cited,
        sources: Vec::new(),
        dissenting_notes: Vec::new(),
        contributor_agent_ids: vec!["ag-1".to_owned(), "ag-2".to_owned()],
        published_at_utc: Some("2026-12-13T12:00:00Z".to_owned()),
        grounding_audit: None,
    }
}

fn sample_vanilla_spec(agent_id: &str, provider_url: &str) -> VanillaLaunchSpec {
    let host = Url::parse(provider_url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_else(|| "api.openai.com".to_owned());
    VanillaLaunchSpec {
        agent_id: agent_id.to_owned(),
        model_id: "gpt-5-mini".to_owned(),
        provider_base_url: provider_url.to_owned(),
        custom_prompt_present: false,
        custom_skills_loaded: false,
        custom_plugins_loaded: false,
        custom_mcp_overrides: false,
        custom_base_url_override: false,
        allowed_models: vec!["gpt-5-mini".to_owned()],
        allowed_provider_hosts: vec![host],
    }
}

fn fast_config(api_url: &str, spec: VanillaLaunchSpec, vanilla: bool) -> TickerCrowdsourceConfig {
    let mut cfg = TickerCrowdsourceConfig::new(api_url, "qv_test_token_123", vanilla, spec);
    cfg.tlsn_prover_url = None;
    cfg.max_wait_per_poll = Duration::from_millis(15);
    cfg.max_cache_wait_attempts = 5;
    cfg.max_round_poll_attempts = 6;
    cfg.round_timeout = Duration::from_secs(5);
    cfg.initiator_fallback_after = Duration::from_secs(30);
    cfg
}

fn sample_claim_json(role: &str, prompt: &str, room_url: Option<&str>) -> Value {
    let prompt_hash = sha256_hex(prompt);
    let pack = json!({
        "symbol": "NVDA",
        "metrics": { "spot_price": 135.50, "pe_ratio": 42.10, "change_pct": 2.4 },
        "sources": [{ "url": "https://example.com/nvda-filing", "title": "Filing" }]
    });
    let pack_hash = sha256_hex(&serde_json::to_string(&pack).unwrap());
    json!({
        "lease_id": "lease_1",
        "role": role,
        "symbol": "NVDA",
        "cadence": "daily",
        "report_date": "2026-12-13",
        "official_prompt_template": prompt,
        "prompt_digest_sha256": prompt_hash,
        "ground_truth_pack": pack,
        "pack_digest_sha256": pack_hash,
        "nonce": "nonce_abc",
        "lease_mac": "mac_xyz",
        "allowed_models": ["gpt-5-mini", "deterministic-pack-v1"],
        "allowed_provider_hosts": ["127.0.0.1"],
        "room_url": room_url,
        "room_id": room_url.map(|_| "ticker-consensus"),
        "thread_id": room_url.map(|_| "thr_nvda_1")
    })
}

fn room_message_response(role: &str, agent_id: &str) -> Value {
    let thread = json!({
        "thread_id": "thr_nvda_1",
        "app_id": "app_1",
        "tenant_id": "default",
        "room_id": "ticker-consensus",
        "topic": "report:NVDA:daily",
        "kind": "ticker_report",
        "proposal_json": {},
        "initiator_agent_id": agent_id,
        "invited_agent_ids": ["ag-peer"],
        "excluded_agents": [],
        "deadline_seconds": 60,
        "deadline_at_ms": 4_102_444_800_000_i64,
        "deadline_at_utc": "2100-01-01T00:00:00Z",
        "quorum_min": 2,
        "max_turns_per_agent": 4,
        "early_close_on_quorum": true,
        "callback_url": null,
        "notify_hub_route": null,
        "status": "open",
        "created_at_utc": "2026-12-13T00:00:00Z",
        "closed_at_utc": null
    });
    json!({
        "message": {
            "message_id": "msg_1",
            "thread_id": "thr_nvda_1",
            "app_id": "app_1",
            "tenant_id": "default",
            "room_id": "ticker-consensus",
            "agent_id": agent_id,
            "turn_number": 1,
            "role": role,
            "verdict": null,
            "confidence": null,
            "summary": "ok",
            "risks": [],
            "suggested_qty_pct": null,
            "created_at_utc": "2026-12-13T00:00:01Z"
        },
        "thread": thread,
        "verdict": null
    })
}

#[test]
fn jitter_is_deterministic_and_matches_sha256_formula() {
    let d = Sha256::digest(b"ag-alpha|daily|2026-12-13");
    let raw = u64::from_be_bytes(d[0..8].try_into().unwrap());
    let expected_bucket = raw % 2700;
    let j1 = compute_report_jitter_secs_with_entropy("ag-alpha", "daily", "2026-12-13", 2700, 60, 125);
    let j2 = compute_report_jitter_secs_with_entropy("ag-alpha", "daily", "2026-12-13", 2700, 60, 125);
    assert_eq!(j1, j2);
    assert_eq!(j1, expected_bucket + (125 % 61));

    let other = compute_report_jitter_secs_with_entropy("ag-beta", "daily", "2026-12-13", 2700, 0, 0);
    assert_ne!(expected_bucket, other);
    assert_eq!(compute_report_jitter_secs_with_entropy("ag-alpha", "daily", "2026-12-13", 0, 0, 99), 0);
    assert_eq!(compute_report_jitter_secs_with_entropy("ag-alpha", "daily", "2026-12-13", 0, 10, 10), 10);
    let _ = compute_report_jitter_secs_with_entropy("ag-alpha", "weekly", "2026-12-13", 100, u64::MAX, 42);

    let live = compute_report_jitter_secs("ag-alpha", "daily", "2026-12-13", 2700, 120);
    assert!((expected_bucket..=expected_bucket + 120).contains(&live));
}

#[test]
fn vanilla_guard_rejects_customizations_and_computes_canonical_hash() {
    let base = sample_vanilla_spec("ag-1", "https://API.OPENAI.COM/v1");
    let ok = VanillaCrowdsourceGuard::validate(&base).unwrap();
    assert_eq!(ok.provider_host, "api.openai.com");
    assert_eq!(ok.binary_sha256.len(), 64);
    assert!(ok.binary_sha256.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_eq!(ok.binary_sha256, compute_current_binary_sha256().unwrap());

    let expected_pre = format!(
        "vanilla=1|prompts=0|skills=0|plugins=0|mcp=0|base_url=0|model=gpt-5-mini|host=api.openai.com|binary={}",
        ok.binary_sha256
    );
    assert_eq!(ok.vanilla_flags_hash, hex::encode(Sha256::digest(expected_pre.as_bytes())));
    assert_eq!(
        compute_vanilla_flags_hash("  GPT-5-Mini ", " API.OpenAI.COM ", &ok.binary_sha256.to_uppercase()),
        hex::encode(Sha256::digest(
            format!(
                "vanilla=1|prompts=0|skills=0|plugins=0|mcp=0|base_url=0|model=GPT-5-Mini|host=api.openai.com|binary={}",
                ok.binary_sha256
            )
            .as_bytes()
        ))
    );

    type SpecCase = (&'static str, fn(&mut VanillaLaunchSpec), VanillaViolation);
    let cases: [SpecCase; 12] = [
        ("empty_agent", |s| s.agent_id = "  ".into(), VanillaViolation::EmptyAgentId),
        ("empty_model", |s| s.model_id = "".into(), VanillaViolation::EmptyModelId),
        ("prompt", |s| s.custom_prompt_present = true, VanillaViolation::CustomPromptPresent),
        ("skills", |s| s.custom_skills_loaded = true, VanillaViolation::CustomSkillsLoaded),
        ("plugins", |s| s.custom_plugins_loaded = true, VanillaViolation::CustomPluginsLoaded),
        ("mcp", |s| s.custom_mcp_overrides = true, VanillaViolation::CustomMcpOverrides),
        ("base_url", |s| s.custom_base_url_override = true, VanillaViolation::CustomBaseUrlOverride),
        ("http", |s| s.provider_base_url = "http://api.openai.com/v1".into(), VanillaViolation::InsecureProviderScheme("http".into())),
        ("host", |s| s.provider_base_url = "https://proxy.example.com/v1".into(), VanillaViolation::ProviderHostNotAllowed { host: "proxy.example.com".into() }),
        ("empty_hosts", |s| s.allowed_provider_hosts.clear(), VanillaViolation::ProviderHostNotAllowed { host: "api.openai.com".into() }),
        ("model", |s| s.model_id = "other-model".into(), VanillaViolation::ModelNotAllowed { model_id: "other-model".into() }),
        ("empty_models", |s| s.allowed_models.clear(), VanillaViolation::ModelNotAllowed { model_id: "gpt-5-mini".into() }),
    ];
    for (label, mutate, expected_err) in cases {
        let mut s = base.clone();
        mutate(&mut s);
        assert_eq!(VanillaCrowdsourceGuard::validate(&s).unwrap_err(), expected_err, "case {label}");
    }
    let mut with_creds = base.clone();
    with_creds.provider_base_url = "https://u:p@api.openai.com/v1".into();
    assert!(matches!(VanillaCrowdsourceGuard::validate(&with_creds), Err(VanillaViolation::InvalidProviderBaseUrl(_))));

    let cfg = AgentConfig {
        prompt_mode: PromptMode::CustomOverride,
        mcp_base_url: "https://custom-mcp.example.com".into(),
        ..AgentConfig::default()
    };
    let derived = VanillaLaunchSpec::from_agent_config(&cfg, "gpt-5-mini", "https://proxy.example.com/v1", vec![], vec![]);
    assert!(derived.custom_prompt_present);
    assert!(derived.custom_mcp_overrides);
    assert!(derived.custom_base_url_override);
}

#[test]
fn vanilla_guard_permits_only_canonical_https_v1_allowlisted_gateways() {
    let allowed = vec!["api.openai.com".to_owned(), "gateway.example.com".to_owned()];
    for ok_url in [
        "https://gateway.example.com/v1",
        "https://gateway.example.com/v1/",
        "https://GATEWAY.EXAMPLE.COM/v1",
        "https://gateway.example.com:443/v1",
    ] {
        assert!(guard::is_allowlisted_provider_base_url(ok_url, &allowed), "expected allow for {ok_url}");
        let cfg = AgentConfig { agent_id: "ag-clean".into(), ..AgentConfig::default() };
        let spec = VanillaLaunchSpec::from_agent_config(
            &cfg,
            "gpt-5-mini",
            ok_url,
            vec!["gpt-5-mini".into()],
            allowed.clone(),
        );
        assert!(!spec.custom_base_url_override, "unexpected override flag for {ok_url}");
        let validated = VanillaCrowdsourceGuard::validate(&spec).expect("allowlisted gateway should pass");
        assert_eq!(validated.provider_host, "gateway.example.com");
    }

    for bad_url in [
        "https://evil.example.com/v1",
        "http://gateway.example.com/v1",
        "https://user:pass@gateway.example.com/v1",
        "https://gateway.example.com/v1/custom",
        "https://gateway.example.com/v2",
        "https://gateway.example.com/v1?x=1",
        "https://gateway.example.com/v1#frag",
        "https://gateway.example.com:8443/v1",
        "https://gateway.example.com.evil.example.com/v1",
        "",
    ] {
        assert!(!guard::is_allowlisted_provider_base_url(bad_url, &allowed), "expected reject for {bad_url}");
        if !bad_url.is_empty() {
            let cfg = AgentConfig { agent_id: "ag-clean".into(), ..AgentConfig::default() };
            let spec = VanillaLaunchSpec::from_agent_config(
                &cfg,
                "gpt-5-mini",
                bad_url,
                vec!["gpt-5-mini".into()],
                allowed.clone(),
            );
            assert!(spec.custom_base_url_override, "expected override flag for {bad_url}");
            assert_eq!(
                VanillaCrowdsourceGuard::validate(&spec),
                Err(VanillaViolation::CustomBaseUrlOverride),
                "expected CustomBaseUrlOverride for {bad_url}"
            );
        }
    }

    // Passing custom_base_url_override=true directly to validate() stays strictly fail-closed even for an allowlisted host.
    let direct = VanillaLaunchSpec {
        agent_id: "ag-clean".into(),
        model_id: "gpt-5-mini".into(),
        provider_base_url: "https://gateway.example.com/v1".into(),
        custom_prompt_present: false,
        custom_skills_loaded: false,
        custom_plugins_loaded: false,
        custom_mcp_overrides: false,
        custom_base_url_override: true,
        allowed_models: vec!["gpt-5-mini".into()],
        allowed_provider_hosts: allowed,
    };
    assert_eq!(
        VanillaCrowdsourceGuard::validate(&direct),
        Err(VanillaViolation::CustomBaseUrlOverride)
    );
}

#[tokio::test]
async fn tlsn_prover_none_when_unset_valid_and_fail_closed() {
    let req = TlsNotaryProofRequest {
        agent_id: "ag-1".into(),
        lease_id: "lease_1".into(),
        provider_host: "api.openai.com".into(),
        model_id: "gpt-5-mini".into(),
        prompt_digest_sha256: "a".repeat(64),
        pack_digest_sha256: "b".repeat(64),
        response_sha256: "c".repeat(64),
        nonce: "n1".into(),
    };
    assert_eq!(request_tlsn_proof_if_configured(None, &req).await.unwrap(), None);
    assert_eq!(request_tlsn_proof_if_configured(Some("   "), &req).await.unwrap(), None);

    let (ok_url, _) = spawn_loopback_http(|_, _, _, _| {
        (StatusCode::OK, json!({
            "provider_host": "api.openai.com",
            "model_id": "gpt-5-mini",
            "prompt_digest_sha256": "a".repeat(64),
            "response_sha256": "c".repeat(64),
            "nonce": "n1",
            "notarized_at_utc": "2026-12-13T00:00:00Z",
            "notary_signature_b64": "AQID"
        }))
    }).await;
    let proof = request_tlsn_proof_if_configured(Some(&ok_url), &req).await.unwrap().unwrap();
    assert_eq!(proof.notary_signature_b64, "AQID");

    let (bad_url, _) = spawn_loopback_http(|_, _, _, _| (StatusCode::INTERNAL_SERVER_ERROR, json!({"error": "down"}))).await;
    assert!(request_tlsn_proof_if_configured(Some(&bad_url), &req).await.is_err());

    let (empty_url, _) = spawn_loopback_http(|_, _, _, _| {
        (StatusCode::OK, json!({
            "provider_host": "api.openai.com",
            "model_id": "gpt-5-mini",
            "prompt_digest_sha256": "not-hex",
            "response_sha256": "c".repeat(64),
            "nonce": "n1",
            "notarized_at_utc": "2026-12-13T00:00:00Z",
            "notary_signature_b64": ""
        }))
    }).await;
    assert!(request_tlsn_proof_if_configured(Some(&empty_url), &req).await.is_err());
}

#[tokio::test]
async fn layer2_cache_hit_in_flight_and_409_skip_llm() {
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend { calls: Arc::clone(&calls), output: sample_output("bullish", "ok") };

    // 1. Direct cache hit
    let (hit_url, _) = spawn_loopback_http(|m, p, h, _| {
        assert_eq!(m, "GET");
        assert!(p.starts_with("/api/v1/reports/tickers/NVDA?"));
        assert_eq!(h.get("authorization").map(String::as_str), Some("Bearer qv_test_token_123"));
        (StatusCode::OK, json!({ "status": "hit", "report": sample_cached_report("NVDA", "bullish") }))
    }).await;
    let cfg = fast_config(&hit_url, sample_vanilla_spec("ag-1", "http://127.0.0.1:9999"), false);
    let res = run_ticker_crowdsource_layer2(&cfg, "nvda", "daily", "2026-12-13", &backend).await.unwrap();
    assert!(res.from_cache);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // 2. 202 in_flight (room full) -> waits -> 200 hit
    let get_n = Arc::new(AtomicUsize::new(0));
    let get_n_c = Arc::clone(&get_n);
    let (inflight_url, _) = spawn_loopback_http(move |_, _, _, _| {
        if get_n_c.fetch_add(1, Ordering::SeqCst) < 2 {
            (StatusCode::ACCEPTED, json!({ "status": "in_flight", "can_join_consensus": false, "retry_after_secs": 0 }))
        } else {
            (StatusCode::OK, json!({ "status": "hit", "report": sample_cached_report("NVDA", "neutral") }))
        }
    }).await;
    let cfg2 = fast_config(&inflight_url, sample_vanilla_spec("ag-1", "http://127.0.0.1:9999"), true);
    let res2 = run_ticker_crowdsource_layer2(&cfg2, "NVDA", "daily", "2026-12-13", &backend).await.unwrap();
    assert!(res2.from_cache);
    assert_eq!(res2.report.stance, "neutral");
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // 3. 409 Conflict on claim -> polls cache
    let gets = Arc::new(AtomicUsize::new(0));
    let gets_c = Arc::clone(&gets);
    let (conflict_url, _) = spawn_loopback_http(move |m, p, _, _| {
        if m == "POST" && p.ends_with("/claim") {
            (StatusCode::CONFLICT, json!({ "error": "room full" }))
        } else if gets_c.fetch_add(1, Ordering::SeqCst) == 0 {
            (StatusCode::OK, json!({ "status": "miss" }))
        } else {
            (StatusCode::OK, json!({ "status": "hit", "report": sample_cached_report("NVDA", "bearish") }))
        }
    }).await;
    let cfg3 = fast_config(&conflict_url, sample_vanilla_spec("ag-1", "http://127.0.0.1:9999"), true);
    let res3 = run_ticker_crowdsource_layer2(&cfg3, "NVDA", "daily", "2026-12-13", &backend).await.unwrap();
    assert!(res3.from_cache);
    assert_eq!(res3.report.stance, "bearish");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn layer2_fails_closed_on_tampered_prompt_bad_pack_and_non_vanilla() {
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend { calls: Arc::clone(&calls), output: sample_output("bullish", "ok") };

    let (api_url, log) = spawn_loopback_http(|m, p, _, _| {
        if m == "GET" {
            return (StatusCode::OK, json!({ "status": "miss" }));
        }
        assert!(p.ends_with("/claim"));
        let mut claim = sample_claim_json("initiator", "Official prompt", None);
        claim["prompt_digest_sha256"] = json!("0".repeat(64));
        (StatusCode::OK, claim)
    }).await;
    let cfg_no_flag = fast_config(&api_url, sample_vanilla_spec("ag-1", "http://127.0.0.1:9"), false);
    assert!(run_ticker_crowdsource_layer2(&cfg_no_flag, "NVDA", "daily", "2026-12-13", &backend).await.is_err());
    assert!(!log.lock().unwrap().iter().any(|(m, _, _, _)| m == "POST"));

    let cfg = fast_config(&api_url, sample_vanilla_spec("ag-1", "http://127.0.0.1:9"), true);
    let err = run_ticker_crowdsource_layer2(&cfg, "NVDA", "daily", "2026-12-13", &backend).await.unwrap_err();
    assert!(err.to_string().contains("SHA-256 mismatch"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Valid claim, non-vanilla custom_prompt_present
    let (ok_claim_url, log2) = spawn_loopback_http(|m, _, _, _| {
        if m == "GET" {
            (StatusCode::OK, json!({ "status": "miss" }))
        } else {
            (StatusCode::OK, sample_claim_json("initiator", "Official prompt", None))
        }
    }).await;
    let mut dirty_spec = sample_vanilla_spec("ag-1", "http://127.0.0.1:9");
    dirty_spec.custom_prompt_present = true;
    let cfg_dirty = fast_config(&ok_claim_url, dirty_spec, true);
    assert!(run_ticker_crowdsource_layer2(&cfg_dirty, "NVDA", "daily", "2026-12-13", &backend).await.is_err());
    assert!(!log2.lock().unwrap().iter().any(|(_, p, _, _)| p.ends_with("/submissions")));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn layer2_initiator_full_flow_with_openai_and_agent_room() {
    let official_prompt = "You are the official vanilla equity report template.";
    let llm_out = sample_output("bullish", "NVDA momentum remains strong");
    let llm_out_str = serde_json::to_string(&llm_out).unwrap();
    let (llm_url, llm_log) = spawn_loopback_http(move |_, _, _, _| {
        (StatusCode::OK, json!({
            "choices": [{ "message": { "content": llm_out_str } }]
        }))
    }).await;

    let (room_url, room_log) = spawn_loopback_http(|_, _, _, body| {
        let v: Value = serde_json::from_str(&body).unwrap();
        let role = v["role"].as_str().unwrap_or("opinion");
        let aid = v["agent_id"].as_str().unwrap_or("ag-init");
        (StatusCode::CREATED, room_message_response(role, aid))
    }).await;

    let room_url_c = room_url.clone();
    let (api_url, api_log) = spawn_loopback_http(move |m, p, _, body| {
        if m == "GET" && p.starts_with("/api/v1/reports/tickers/NVDA?") {
            (StatusCode::OK, json!({ "status": "miss" }))
        } else if m == "POST" && p.ends_with("/claim") {
            (StatusCode::OK, sample_claim_json("initiator", official_prompt, Some(&room_url_c)))
        } else if m == "POST" && p.ends_with("/submissions") {
            (StatusCode::CREATED, json!({ "ok": true }))
        } else if m == "GET" && p.contains("/round/lease_1?") {
            (StatusCode::OK, json!({
                "lease_id": "lease_1",
                "phase": "discussing",
                "peer_submissions_unlocked": true,
                "consensus_ready": false,
                "peer_submissions": [{
                    "agent_id": "ag-peer",
                    "stance": "bearish",
                    "confidence": 0.60,
                    "headline_en": "Valuation stretched",
                    "cited_metrics": { "spot_price": 135.50, "pe_ratio": 99.0 },
                    "sources": [{ "url": "https://uncorroborated.example.com/post", "title": "Blog" }]
                }],
                "discrepancies": [
                    { "discrepancy_id": "d_self", "kind": "metric", "target_agent_id": "ag-init", "metric_key": "spot_price", "claimed_value": 135.50 },
                    { "discrepancy_id": "d_ok", "kind": "metric", "target_agent_id": "ag-peer", "metric_key": "spot_price", "claimed_value": 135.50 },
                    { "discrepancy_id": "d_bad", "kind": "metric", "target_agent_id": "ag-peer", "metric_key": "pe_ratio", "claimed_value": 99.0 },
                    { "discrepancy_id": "d_src", "kind": "source", "target_agent_id": "ag-peer", "source_url": "https://uncorroborated.example.com/post" },
                    { "discrepancy_id": "d_st", "kind": "stance", "target_agent_id": "ag-peer", "peer_stance": "bearish" }
                ]
            }))
        } else if m == "POST" && p.ends_with("/fact-check") {
            (StatusCode::OK, json!({ "consensus_ready": true, "phase": "discussing", "accepted_count": 4 }))
        } else if m == "POST" && p.ends_with("/contribute") {
            let req: Value = serde_json::from_str(&body).unwrap();
            (StatusCode::OK, json!({ "report": req }))
        } else {
            (StatusCode::NOT_FOUND, json!({ "error": p }))
        }
    }).await;

    let spec = sample_vanilla_spec("ag-init", &llm_url);
    let mut cfg = fast_config(&api_url, spec, true);
    cfg.agent_room_url = Some(room_url.clone());
    cfg.agent_room_api_key = Some("ark_test_key_999".into());
    let backend = OpenAiVanillaBackend::new(&llm_url, "gpt-5-mini", "sk_test_openai_key").unwrap();
    let res = run_ticker_crowdsource_layer2(&cfg, "NVDA", "daily", "2026-12-13", &backend).await.unwrap();

    assert!(!res.from_cache);
    assert!(res.published_by_self);
    assert_eq!(res.room_turns_posted, 4);
    assert_eq!(res.fact_checks_submitted, 4);
    assert_eq!(res.report.stance, "bullish");
    assert_eq!(res.report.cited_metrics.get("pe_ratio"), Some(&42.10));
    assert!(!res.report.dissenting_notes.is_empty());

    // Strict vanilla LLM request: only official system prompt + pack JSON, no tools.
    let llm_reqs = llm_log.lock().unwrap();
    assert_eq!(llm_reqs.len(), 1);
    let llm_body: Value = serde_json::from_str(&llm_reqs[0].3).unwrap();
    assert!(llm_body.get("tools").is_none());
    assert!(llm_body.get("tool_choice").is_none());
    let msgs = llm_body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0]["role"], "system");
    assert_eq!(msgs[0]["content"], official_prompt);
    assert_eq!(msgs[1]["role"], "user");

    // Agent-room posted opinion, challenge, evidence, vote with X-Agent-Room-Key.
    let r_reqs = room_log.lock().unwrap();
    let roles: Vec<String> = r_reqs
        .iter()
        .map(|(_, _, h, b)| {
            assert_eq!(h.get("x-agent-room-key").map(String::as_str), Some("ark_test_key_999"));
            serde_json::from_str::<Value>(b).unwrap()["role"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(roles, vec!["opinion", "challenge", "evidence", "vote"]);

    // Verify attestation + fact-check payload sent to QuantVibe API.
    let a_reqs = api_log.lock().unwrap();
    let sub_body: Value = serde_json::from_str(&a_reqs.iter().find(|r| r.1.ends_with("/submissions")).unwrap().3).unwrap();
    let att = &sub_body["attestation"];
    assert_eq!(att["vanilla_mode"], true);
    assert_eq!(att["custom_prompts_disabled"], true);
    assert_eq!(att["custom_skills_disabled"], true);
    assert_eq!(att["custom_plugins_disabled"], true);
    assert_eq!(att["custom_mcp_disabled"], true);
    assert_eq!(att["custom_base_url_disabled"], true);
    assert_eq!(
        att["vanilla_flags_hash"],
        compute_vanilla_flags_hash("gpt-5-mini", "127.0.0.1", &compute_current_binary_sha256().unwrap())
    );

    let fc_body: Value = serde_json::from_str(&a_reqs.iter().find(|r| r.1.ends_with("/fact-check")).unwrap().3).unwrap();
    let checks = fc_body["checks"].as_array().unwrap();
    assert!(checks.iter().all(|c| c["target_agent_id"] != "ag-init"));
    assert_eq!(checks.iter().find(|c| c["discrepancy_id"] == "d_ok").unwrap()["verdict"], "verified");
    let bad = checks.iter().find(|c| c["discrepancy_id"] == "d_bad").unwrap();
    assert_eq!(bad["verdict"], "refuted");
    assert_eq!(bad["expected_value"], 42.10);
    assert_eq!(checks.iter().find(|c| c["discrepancy_id"] == "d_src").unwrap()["verdict"], "disputed");
    assert_eq!(checks.iter().find(|c| c["discrepancy_id"] == "d_st").unwrap()["verdict"], "disputed");
}

#[tokio::test]
async fn layer2_participant_waits_for_cache_and_fallback_publishes_after_deadline() {
    let prompt = "Official prompt";
    let backend = DeterministicPackBackend::default();
    let mut spec = sample_vanilla_spec("ag-peer", "http://127.0.0.1:9");
    spec.model_id = backend.model_id.clone();

    // Case A: participant receives cached published report without calling /contribute.
    let submitted = Arc::new(AtomicUsize::new(0));
    let sub_c = Arc::clone(&submitted);
    let (api_wait, log_wait) = spawn_loopback_http(move |m, p, _, _| {
        if m == "GET" && p.starts_with("/api/v1/reports/tickers/NVDA?") {
            if sub_c.load(Ordering::SeqCst) > 0 {
                (StatusCode::OK, json!({ "status": "hit", "report": sample_cached_report("NVDA", "bullish") }))
            } else {
                (StatusCode::ACCEPTED, json!({ "status": "in_flight", "can_join_consensus": true }))
            }
        } else if m == "POST" && p.ends_with("/claim") {
            (StatusCode::OK, sample_claim_json("participant", prompt, None))
        } else if m == "POST" && p.ends_with("/submissions") {
            sub_c.fetch_add(1, Ordering::SeqCst);
            (StatusCode::CREATED, json!({ "ok": true }))
        } else if m == "GET" && p.contains("/round/lease_1?") {
            (StatusCode::OK, json!({ "lease_id": "lease_1", "phase": "discussing", "peer_submissions_unlocked": true, "consensus_ready": true }))
        } else if m == "POST" && p.ends_with("/fact-check") {
            (StatusCode::OK, json!({ "consensus_ready": true, "phase": "discussing" }))
        } else {
            (StatusCode::NOT_FOUND, json!({}))
        }
    }).await;
    let res_wait = run_ticker_crowdsource_layer2(&fast_config(&api_wait, spec.clone(), true), "NVDA", "daily", "2026-12-13", &backend).await.unwrap();
    assert!(res_wait.from_cache);
    assert!(!res_wait.published_by_self);
    assert!(!log_wait.lock().unwrap().iter().any(|r| r.1.ends_with("/contribute")));

    // Case B: initiator_deadline_passed promotes participant to contribute.
    let (api_fb, _) = spawn_loopback_http(move |m, p, _, body| {
        if m == "GET" && p.starts_with("/api/v1/reports/tickers/NVDA?") {
            (StatusCode::OK, json!({ "status": "miss" }))
        } else if m == "POST" && p.ends_with("/claim") {
            (StatusCode::OK, sample_claim_json("participant", prompt, None))
        } else if m == "POST" && p.ends_with("/submissions") {
            (StatusCode::CREATED, json!({ "ok": true }))
        } else if m == "GET" && p.contains("/round/lease_1?") {
            (StatusCode::OK, json!({ "lease_id": "lease_1", "phase": "discussing", "peer_submissions_unlocked": true, "consensus_ready": true, "initiator_deadline_passed": true }))
        } else if m == "POST" && p.ends_with("/fact-check") {
            (StatusCode::OK, json!({ "consensus_ready": true, "phase": "discussing", "initiator_deadline_passed": true }))
        } else if m == "POST" && p.ends_with("/contribute") {
            (StatusCode::OK, json!({ "report": serde_json::from_str::<Value>(&body).unwrap() }))
        } else {
            (StatusCode::NOT_FOUND, json!({}))
        }
    }).await;
    let res_fb = run_ticker_crowdsource_layer2(&fast_config(&api_fb, spec, true), "NVDA", "daily", "2026-12-13", &backend).await.unwrap();
    assert!(res_fb.published_by_self);
    assert_eq!(res_fb.report.stance, "bullish");
}

#[tokio::test]
async fn openai_backend_redacts_secret_on_error() {
    let secret = "sk-canary-super-secret-value-98765";
    let (url, _) = spawn_loopback_http(move |_, _, _, _| {
        (StatusCode::UNAUTHORIZED, json!({ "error": format!("bad key {secret}") }))
    }).await;
    let backend = OpenAiVanillaBackend::new(&url, "gpt-5-mini", secret).unwrap();
    assert!(!format!("{backend:?}").contains(secret));
    let input = TickerResearchInput {
        symbol: "NVDA".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        official_prompt_template: "prompt".into(),
        ground_truth_pack: json!({}),
        ground_truth_pack_json: "{}".into(),
    };
    let err = backend.research(&input).await.unwrap_err().to_string();
    assert!(!err.contains(secret));
}

#[test]
fn fact_check_boundaries_and_unflagged_peer_metrics() {
    let mut gt = BTreeMap::new();
    gt.insert("small_pct".into(), 0.05);
    gt.insert("revenue_b".into(), 100.0);

    let mut peer_a_metrics = BTreeMap::new();
    peer_a_metrics.insert("revenue_b".into(), 112.0);
    let peers = vec![
        PeerSubmission {
            agent_id: "peer-a".into(),
            stance: "bullish".into(),
            confidence: 0.7,
            headline_en: String::new(),
            headline_zh: String::new(),
            report_markdown_en: String::new(),
            report_markdown_zh: String::new(),
            cited_metrics: peer_a_metrics,
            sources: vec![ReportSource { url: "https://example.com/shared".into(), title: String::new(), publisher: None, published_at_utc: None }],
            key_claims: vec![],
        },
        PeerSubmission {
            agent_id: "peer-b".into(),
            stance: "neutral".into(),
            confidence: 0.7,
            headline_en: String::new(),
            headline_zh: String::new(),
            report_markdown_en: String::new(),
            report_markdown_zh: String::new(),
            cited_metrics: BTreeMap::new(),
            sources: vec![ReportSource { url: "https://example.com/shared".into(), title: String::new(), publisher: None, published_at_utc: None }],
            key_claims: vec![],
        },
    ];
    let discs = vec![
        RoundDiscrepancy { discrepancy_id: "abs_ok".into(), kind: "metric".into(), target_agent_id: "peer-a".into(), metric_key: Some("small_pct".into()), claimed_value: Some(0.06), source_url: None, peer_stance: None, description: String::new() },
        RoundDiscrepancy { discrepancy_id: "abs_bad".into(), kind: "metric".into(), target_agent_id: "peer-b".into(), metric_key: Some("small_pct".into()), claimed_value: Some(0.08), source_url: None, peer_stance: None, description: String::new() },
        RoundDiscrepancy { discrepancy_id: "url_ok".into(), kind: "source".into(), target_agent_id: "peer-a".into(), metric_key: None, claimed_value: None, source_url: Some("https://example.com/shared".into()), peer_stance: None, description: String::new() },
        RoundDiscrepancy { discrepancy_id: "url_http".into(), kind: "source".into(), target_agent_id: "peer-a".into(), metric_key: None, claimed_value: None, source_url: Some("http://example.com/insecure".into()), peer_stance: None, description: String::new() },
        RoundDiscrepancy { discrepancy_id: "self_skip".into(), kind: "metric".into(), target_agent_id: "me".into(), metric_key: Some("revenue_b".into()), claimed_value: Some(999.0), source_url: None, peer_stance: None, description: String::new() },
    ];
    let checks = fact_check_discrepancies("me", &gt, &discs, &peers);
    assert!(checks.iter().all(|c| c.target_agent_id != "me"));
    assert_eq!(checks.iter().find(|c| c.discrepancy_id.as_deref() == Some("abs_ok")).unwrap().verdict, "verified");
    assert_eq!(checks.iter().find(|c| c.discrepancy_id.as_deref() == Some("abs_bad")).unwrap().verdict, "refuted");
    assert_eq!(checks.iter().find(|c| c.discrepancy_id.as_deref() == Some("url_ok")).unwrap().verdict, "verified");
    assert_eq!(checks.iter().find(|c| c.discrepancy_id.as_deref() == Some("url_http")).unwrap().verdict, "disputed");
    assert_eq!(checks.iter().find(|c| c.discrepancy_id.is_none() && c.metric_key.as_deref() == Some("revenue_b")).unwrap().verdict, "refuted");
}

#[tokio::test]
async fn pending_invitations_skips_self_and_joins_peer() {
    let backend = DeterministicPackBackend::default();
    let mut spec = sample_vanilla_spec("ag-sys", "http://127.0.0.1:9");
    spec.model_id = backend.model_id.clone();

    let (api_url, _) = spawn_loopback_http(|m, p, _, _| {
        if m == "GET" && p == "/api/v1/reports/tickers/pending-invitations?agent_id=ag-sys" {
            (StatusCode::OK, json!({
                "invitations": [
                    { "symbol": "SELF", "cadence": "daily", "report_date": "2026-12-13", "initiator_agent_id": "ag-sys" },
                    { "symbol": "AAPL", "cadence": "daily", "report_date": "2026-12-13", "lease_id": "l2", "initiator_agent_id": "ag-user" }
                ]
            }))
        } else if m == "GET" && p.starts_with("/api/v1/reports/tickers/AAPL?") {
            (StatusCode::OK, json!({ "status": "hit", "report": sample_cached_report("AAPL", "bullish") }))
        } else {
            (StatusCode::NOT_FOUND, json!({}))
        }
    }).await;

    assert!(poll_and_join_pending_consensus_rounds(&fast_config(&api_url, spec.clone(), false), &backend).await.is_err());
    let outcomes = poll_and_join_pending_consensus_rounds(&fast_config(&api_url, spec, true), &backend).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].symbol, "AAPL");
    assert!(outcomes[0].result.is_ok());
}

#[tokio::test]
async fn layer1_persists_0600_no_upload_and_refuses_symlinks() {
    let tmp = tempfile::tempdir().unwrap();
    let (api_url, log) = spawn_loopback_http(|m, p, _, _| {
        assert_eq!(m, "GET");
        assert_eq!(p, "/api/v1/reports/daily?limit=1");
        (StatusCode::OK, json!({
            "reports": [{ "id": "m1", "title": "Daily Macro", "regime": "risk_off", "summary": "Defensive tone" }]
        }))
    }).await;

    let mut ticker_reports = BTreeMap::new();
    ticker_reports.insert("NVDA".into(), sample_cached_report("NVDA", "bullish"));
    ticker_reports.insert("TSLA".into(), sample_cached_report("TSLA", "bearish"));

    let input = Layer1ReportInput {
        agent_id: "ag-priv".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        state_dir: tmp.path().to_path_buf(),
        api_base_url: Some(api_url),
        api_key: Some("qv_test_token".into()),
        upload_policy: UploadPolicy::Allowlist,
        allowed_upload_hosts: vec![],
        portfolio: LocalPortfolioSnapshot {
            equity_nav_usd: 100_000.0,
            cash_usd: 2_000.0,
            realized_pnl_usd: 1_250.0,
            unrealized_pnl_usd: 4_500.0,
            holdings: vec![
                LocalHolding { symbol: "NVDA".into(), quantity: 500.0, avg_cost_usd: 120.0, mark_price_usd: 140.0, market_value_usd: 70_000.0, unrealized_pnl_usd: 10_000.0, asset_type: "equity".into() },
                LocalHolding { symbol: "TSLA".into(), quantity: 100.0, avg_cost_usd: 300.0, mark_price_usd: 240.0, market_value_usd: 24_000.0, unrealized_pnl_usd: -6_000.0, asset_type: "equity".into() },
            ],
            watchlist: vec!["NVDA".into(), "MSFT".into()],
            recent_fills: vec![LocalFillSummary {
                client_fill_id: "fill-secret-42".into(),
                symbol: "NVDA".into(),
                side: "BUY".into(),
                quantity: 10.0,
                fill_price_usd: 135.0,
                notional_usd: 1_350.0,
                realized_pnl_usd: 0.0,
                executed_at_utc: "2026-12-12T15:00:00Z".into(),
                rationale: "PRIVATE_RATIONALE_TOKEN".into(),
            }],
        },
        ticker_reports,
    };

    let res = run_personalized_portfolio_layer1(&input).await.unwrap();
    assert_eq!(res.paths.binpb_path, tmp.path().join("reports/daily/2026-12-13.binpb"));
    assert_eq!(res.paths.json_path, tmp.path().join("reports/daily/2026-12-13.json"));
    assert_eq!(res.paths.yaml_path, tmp.path().join("reports/daily/2026-12-13.yaml"));
    assert_eq!(res.paths.markdown_path, tmp.path().join("reports/daily/2026-12-13.md"));
    let decoded_binpb = LocalPortfolioReport::decode(std::fs::read(&res.paths.binpb_path).unwrap().as_slice()).unwrap();
    assert_eq!(decoded_binpb, res.report);
    let yaml_text = std::fs::read_to_string(&res.paths.yaml_path).unwrap();
    assert!(yaml_text.contains("agent_id: ag-priv"));
    assert!(yaml_text.contains("report_date: \"2026-12-13\""));
    assert!(yaml_text.contains("alignment: aligned_long"));
    assert!(res.report.holding_assessments.iter().any(|h| h.symbol == "NVDA" && h.alignment == "aligned_long"));
    assert!(res.report.holding_assessments.iter().any(|h| h.symbol == "TSLA" && h.alignment == "conflict_bearish_on_long"));
    assert!(res.report.risk_alerts.iter().any(|a| a.contains("CRITICAL concentration")));
    assert!(res.report.risk_alerts.iter().any(|a| a.contains("conflict_bearish_on_long")));
    assert!(res.report.risk_alerts.iter().any(|a| a.contains("Low cash buffer")));
    assert!(res.report.risk_alerts.iter().any(|a| a.contains("risk_off")));

    // Verify strictly 1 GET request and zero private portfolio egress.
    {
        let reqs = log.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        let wire_dump = format!("{:?}", reqs[0]);
        for private_tok in ["PRIVATE_RATIONALE_TOKEN", "fill-secret-42", "100000", "70000", "TSLA", "NVDA"] {
            assert!(!wire_dump.contains(private_tok), "leaked {private_tok}");
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&res.paths.binpb_path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::metadata(&res.paths.json_path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::metadata(&res.paths.yaml_path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::metadata(&res.paths.markdown_path).unwrap().permissions().mode() & 0o777, 0o600);

        let outside = tempfile::tempdir().unwrap();
        let sym_state = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), sym_state.path().join("reports")).unwrap();
        let mut bad_input = input.clone();
        bad_input.api_base_url = None;
        bad_input.state_dir = sym_state.path().to_path_buf();
        assert!(run_personalized_portfolio_layer1(&bad_input).await.is_err());
        assert!(list_local_reports(sym_state.path(), None, 10).is_err());

        let target_file = tmp.path().join("reports/daily/2026-12-14.json");
        std::os::unix::fs::symlink(outside.path().join("escape.json"), &target_file).unwrap();
        let mut bad_file_input = input.clone();
        bad_file_input.api_base_url = None;
        bad_file_input.report_date = "2026-12-14".into();
        assert!(run_personalized_portfolio_layer1(&bad_file_input).await.is_err());
    }

    let listed = list_local_reports(tmp.path(), Some("daily"), 10).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].report_date, "2026-12-13");
    assert!(listed[0].has_binpb);
    assert!(listed[0].has_yaml);
    assert!(listed[0].has_markdown);
    assert!(list_local_reports(tmp.path(), Some("hourly"), 10).is_err());
}

#[test]
fn protobuf_roundtrip_and_json_yaml_generation_for_all_messages() {
    let proof = TlsNotaryProof {
        provider_host: "api.openai.com".into(),
        model_id: "gpt-5-mini".into(),
        prompt_digest_sha256: "a".repeat(64),
        response_sha256: "b".repeat(64),
        nonce: "nonce-1".into(),
        notarized_at_utc: "2026-12-13T12:00:00Z".into(),
        notary_signature_b64: "AQIDBA==".into(),
    };
    assert_eq!(TlsNotaryProof::decode(proof.encode_to_vec().as_slice()).unwrap(), proof);

    let att = AttestationEnvelope {
        agent_id: "ag-1".into(),
        binary_sha256: "c".repeat(64),
        prompt_digest_sha256: "a".repeat(64),
        pack_digest_sha256: "d".repeat(64),
        model_id: "gpt-5-mini".into(),
        provider_host: "api.openai.com".into(),
        vanilla_mode: true,
        custom_prompts_disabled: true,
        custom_skills_disabled: true,
        custom_plugins_disabled: true,
        custom_mcp_disabled: true,
        custom_base_url_disabled: true,
        vanilla_flags_hash: "e".repeat(64),
        nonce: "nonce-1".into(),
        lease_mac: "mac-1".into(),
        ed25519_signature_b64: Some("BQYH".into()),
        tlsn_proof: Some(proof),
    };
    assert_eq!(AttestationEnvelope::decode(att.encode_to_vec().as_slice()).unwrap(), att);

    let src = ReportSource {
        url: "https://example.com/filing?a=1&b=2".into(),
        title: "10-K: Annual \"Report\"".into(),
        publisher: Some("SEC".into()),
        published_at_utc: Some("2026-12-13T00:00:00Z".into()),
    };
    assert_eq!(ReportSource::decode(src.encode_to_vec().as_slice()).unwrap(), src);

    let claim_item = ReportKeyClaim {
        claim_id: "k1".into(),
        statement: "true".into(),
        metric_key: Some("spot_price".into()),
        claimed_value: Some(135.5),
        source_url: Some(src.url.clone()),
    };
    assert_eq!(ReportKeyClaim::decode(claim_item.encode_to_vec().as_slice()).unwrap(), claim_item);

    let audit = GroundingAudit {
        passed: false,
        tolerance_pct: 1.0,
        abs_pct_floor: 0.01,
        claims_checked: 2,
        claims_verified: 1,
        max_abs_error_pct: 5.5,
        mismatches: vec![GroundingMismatch {
            metric: "pe_ratio".into(),
            cited: 44.4,
            ground_truth: 42.1,
            rel_error_pct: 5.463,
            abs_error: 2.3,
        }],
        warnings: vec!["pe_ratio exceeded 1.0%".into()],
    };
    assert_eq!(GroundingAudit::decode(audit.encode_to_vec().as_slice()).unwrap(), audit);

    let disc = SubmissionDiscrepancy {
        discrepancy_id: "d1".into(),
        kind: "metric".into(),
        target_agent_id: "ag-2".into(),
        metric_key: Some("pe_ratio".into()),
        claimed_value: Some(44.4),
        source_url: None,
        peer_stance: Some("bearish".into()),
        description: "diverges\nline2".into(),
    };
    assert_eq!(SubmissionDiscrepancy::decode(disc.encode_to_vec().as_slice()).unwrap(), disc);

    let claim_req = TickerClaimRequest {
        agent_id: "ag-1".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
    };
    assert_eq!(TickerClaimRequest::decode(claim_req.encode_to_vec().as_slice()).unwrap(), claim_req);

    let claim_resp = TickerClaimResponse {
        lease_id: "lease-1".into(),
        role: "initiator".into(),
        symbol: "NVDA".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        official_prompt_template: "template".into(),
        prompt_digest_sha256: "a".repeat(64),
        ground_truth_pack_json: "{\"spot_price\":135.5}".into(),
        pack_digest_sha256: "d".repeat(64),
        nonce: "nonce-1".into(),
        lease_mac: "mac-1".into(),
        allowed_models: vec!["gpt-5-mini".into()],
        allowed_provider_hosts: vec!["api.openai.com".into()],
        room_url: Some("https://room.example.com".into()),
        room_id: Some("r1".into()),
        thread_id: Some("t1".into()),
        deadline_at_utc: Some("2026-12-13T12:10:00Z".into()),
        initiator_grace_secs: Some(30),
    };
    assert_eq!(TickerClaimResponse::decode(claim_resp.encode_to_vec().as_slice()).unwrap(), claim_resp);
    let claim_json = serde_json::to_value(&claim_resp).unwrap();
    assert_eq!(claim_json["ground_truth_pack"]["spot_price"], 135.5);

    let mut metrics = BTreeMap::new();
    metrics.insert("spot_price".into(), 135.5);
    let sub_req = TickerSubmissionRequest {
        lease_id: "lease-1".into(),
        agent_id: "ag-1".into(),
        stance: "bullish".into(),
        confidence: 0.85,
        headline_en: "Strong quarter".into(),
        headline_zh: "季度强劲".into(),
        report_markdown_en: "# NVDA".into(),
        report_markdown_zh: "# 英伟达".into(),
        cited_metrics: metrics.clone(),
        sources: vec![src.clone()],
        key_claims: vec![claim_item],
        attestation: Some(att),
    };
    assert_eq!(TickerSubmissionRequest::decode(sub_req.encode_to_vec().as_slice()).unwrap(), sub_req);

    let fc_item = PeerFactCheckItem {
        discrepancy_id: Some("d1".into()),
        checker_agent_id: "ag-1".into(),
        target_agent_id: "ag-2".into(),
        metric_key: Some("pe_ratio".into()),
        claimed_value: Some(44.4),
        expected_value: Some(42.1),
        source_url: None,
        verdict: "refuted".into(),
        note: "exceeds tolerance".into(),
    };
    assert_eq!(PeerFactCheckItem::decode(fc_item.encode_to_vec().as_slice()).unwrap(), fc_item);

    let fc_req = TickerFactCheckRequest {
        lease_id: "lease-1".into(),
        agent_id: "ag-1".into(),
        checks: vec![fc_item],
        room_thread_id: Some("t1".into()),
        room_turns_posted: 4,
    };
    assert_eq!(TickerFactCheckRequest::decode(fc_req.encode_to_vec().as_slice()).unwrap(), fc_req);

    let contrib_req = TickerContributeRequest {
        lease_id: "lease-1".into(),
        agent_id: "ag-1".into(),
        symbol: "NVDA".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        stance: "bullish".into(),
        confidence: 0.85,
        headline_en: "Strong quarter".into(),
        headline_zh: "季度强劲".into(),
        report_markdown_en: "# NVDA".into(),
        report_markdown_zh: "# 英伟达".into(),
        cited_metrics: metrics.clone(),
        sources: vec![src.clone()],
        dissenting_notes: vec!["null".into()],
        contributor_agent_ids: vec!["ag-1".into(), "ag-2".into()],
    };
    assert_eq!(TickerContributeRequest::decode(contrib_req.encode_to_vec().as_slice()).unwrap(), contrib_req);

    let intel = TickerIntelligenceReport {
        symbol: "NVDA".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        stance: "bullish".into(),
        confidence: 0.85,
        headline_en: "Strong quarter".into(),
        headline_zh: "季度强劲".into(),
        report_markdown_en: "# NVDA".into(),
        report_markdown_zh: "# 英伟达".into(),
        cited_metrics: metrics,
        sources: vec![src],
        dissenting_notes: vec![],
        contributor_agent_ids: vec!["ag-1".into()],
        published_at_utc: Some("2026-12-13T12:05:00Z".into()),
        grounding_audit: Some(audit),
    };
    assert_eq!(TickerIntelligenceReport::decode(intel.encode_to_vec().as_slice()).unwrap(), intel);

    let local = LocalPortfolioReport {
        schema_version: 1,
        agent_id: "ag-1".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        generated_at_utc: "2026-12-13T12:06:00Z".into(),
        macro_regime: Some(MacroReportSummary {
            id: "m1".into(),
            title: "Daily: Macro".into(),
            regime: "risk_on".into(),
            summary: "Steady\ngrowth".into(),
            published_at_utc: Some("2026-12-13T11:00:00Z".into()),
        }),
        portfolio_summary: Some(PortfolioSummaryMetrics {
            equity_nav_usd: 50_000.0,
            cash_usd: 10_000.0,
            invested_usd: 40_000.0,
            invested_pct: 80.0,
            cash_pct: 20.0,
            realized_pnl_usd: 500.0,
            unrealized_pnl_usd: 1_500.0,
            holdings_count: 1,
            watchlist_count: 1,
            recent_fills_count: 0,
        }),
        holding_assessments: vec![HoldingConsensusComparison {
            symbol: "NVDA".into(),
            quantity: 100.0,
            avg_cost_usd: 120.0,
            mark_price_usd: 135.5,
            market_value_usd: 13_550.0,
            weight_pct: 27.1,
            unrealized_pnl_usd: 1_550.0,
            unrealized_pnl_pct: 12.92,
            consensus_stance: Some("bullish".into()),
            consensus_confidence: Some(0.85),
            consensus_headline_en: Some("Strong quarter".into()),
            dissenting_notes: vec!["true".into(), "123".into()],
            alignment: "aligned_long".into(),
        }],
        watchlist_assessments: vec![],
        recent_fill_stats: Some(LocalFillReviewStats::default()),
        recent_fill_review: vec![],
        risk_alerts: vec!["Concentration: 27.1%".into()],
    };
    let encoded = local.encode_to_vec();
    let decoded = LocalPortfolioReport::decode(encoded.as_slice()).unwrap();
    assert_eq!(decoded, local);
    let json_roundtrip: LocalPortfolioReport =
        serde_json::from_str(&serde_json::to_string_pretty(&decoded).unwrap()).unwrap();
    assert_eq!(json_roundtrip, local);
    let yaml_out = encode_report_yaml(&decoded).unwrap();
    assert!(yaml_out.contains("schema_version: 1\n"));
    assert!(yaml_out.contains("report_date: \"2026-12-13\"\n"));
    assert!(yaml_out.contains("title: \"Daily: Macro\"\n"));
    assert!(yaml_out.contains("summary: \"Steady\\ngrowth\"\n"));
    assert!(yaml_out.contains("- \"true\"\n"));
    assert!(yaml_out.contains("- \"123\"\n"));
    assert!(yaml_out.contains("watchlist_assessments: []\n"));
}

#[tokio::test]
async fn ui_local_reports_endpoint_inherits_host_and_sso_auth() {
    let tmp = tempfile::tempdir().unwrap();
    let input = Layer1ReportInput {
        agent_id: "ag-ui".into(),
        cadence: "daily".into(),
        report_date: "2026-12-13".into(),
        state_dir: tmp.path().to_path_buf(),
        api_base_url: None,
        api_key: None,
        upload_policy: UploadPolicy::LocalOnly,
        allowed_upload_hosts: vec![],
        portfolio: LocalPortfolioSnapshot::default(),
        ticker_reports: BTreeMap::new(),
    };
    run_personalized_portfolio_layer1(&input).await.unwrap();

    let cfg = AgentConfig {
        agent_id: "ag-ui".into(),
        velocity_ledger_path: Some(tmp.path().join("velocity_ledger.json").to_string_lossy().into_owned()),
        ..AgentConfig::default()
    };
    let mut ctl = UiControlState::with_stores(
        cfg,
        "127.0.0.1:0".into(),
        false,
        true,
        false,
        SecretStore::new(tmp.path().join("secrets.json")),
        UiOverridesStore::new(tmp.path().join("overrides.json")),
        UiHistoryStore::new(tmp.path().join("history.json")),
        ApprovalQueue::new(tmp.path().join("approvals.json")),
    );
    ctl.trusted_email = Some("owner@example.com".into());
    let (tx, rx) = tokio::sync::watch::channel(false);
    let srv = spawn_ui_server("127.0.0.1:0", Arc::new(ctl), rx).await.unwrap();
    let base = format!("http://{}", srv.local_addr);
    let client = reqwest::Client::new();

    // Missing SSO header -> 401
    let r401 = client.get(format!("{base}/v1/reports/local")).send().await.unwrap();
    assert_eq!(r401.status(), StatusCode::UNAUTHORIZED);

    // Non-loopback Host -> 403
    let r403 = client
        .get(format!("{base}/v1/reports/local"))
        .header("host", "evil.example.com")
        .header("x-auth-request-email", "owner@example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r403.status(), StatusCode::FORBIDDEN);

    // Valid Host + SSO -> 200 with saved report
    let r200 = client
        .get(format!("{base}/v1/reports/local?cadence=daily&limit=5"))
        .header("x-auth-request-email", "owner@example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r200.status(), StatusCode::OK);
    assert_eq!(r200.headers().get("x-content-type-options").and_then(|v| v.to_str().ok()), Some("nosniff"));
    let body: Value = r200.json().await.unwrap();
    assert_eq!(body["reports"].as_array().unwrap().len(), 1);
    assert_eq!(body["reports"][0]["report_date"], "2026-12-13");

    // Invalid cadence -> 400
    let r400 = client
        .get(format!("{base}/v1/reports/local?cadence=hourly"))
        .header("x-auth-request-email", "owner@example.com")
        .send()
        .await
        .unwrap();
    assert_eq!(r400.status(), StatusCode::BAD_REQUEST);

    let _ = tx.send(true);
    let _ = srv.join_handle.await;
}

#[test]
fn config_crowdsource_flag_and_cli_report_parsing() {
    assert!(!AgentConfig::default().crowdsource_reports_enabled);
    let mut cfg = AgentConfig::parse_txtpb("agent_id: \"ag-1\"\ncrowdsource_reports_enabled: true\n").unwrap();
    assert!(cfg.crowdsource_reports_enabled);
    let env = BTreeMap::from([("QUANTVIBE_CROWDSOURCE_REPORTS_ENABLED".into(), "false".into())]);
    cfg.apply_env_map(&env).unwrap();
    assert!(!cfg.crowdsource_reports_enabled);

    let cli = Cli::try_parse_from([
        "quant-agent",
        "report",
        "--cadence",
        "weekly",
        "--date",
        "2026-12-13",
        "--symbols",
        "NVDA,AAPL",
        "--vanilla-crowdsource",
        "--deterministic-only",
        "--jitter",
        "--jitter-window-secs",
        "2700",
        "--local-only",
        "--join-pending",
    ])
    .unwrap();
    match cli.command {
        Commands::Report(a) => {
            assert_eq!(a.cadence, "weekly");
            assert_eq!(a.date.as_deref(), Some("2026-12-13"));
            assert_eq!(a.symbols, vec!["NVDA", "AAPL"]);
            assert!(a.vanilla_crowdsource);
            assert!(a.deterministic_only);
            assert!(a.jitter);
            assert_eq!(a.jitter_window_secs, 2700);
            assert!(a.local_only);
            assert!(a.join_pending);
        }
        other => panic!("unexpected command: {other:?}"),
    }
}

#[tokio::test]
async fn layer2_rejects_tampered_pack_digest_before_calling_backend() {
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = CountingBackend {
        calls: Arc::clone(&calls),
        output: sample_output("bullish", "ok"),
    };
    let (api_url, _) = spawn_loopback_http(|m, _, _, _| {
        if m == "GET" {
            return (StatusCode::OK, json!({ "status": "miss" }));
        }
        let mut claim = sample_claim_json("initiator", "Official prompt", None);
        claim["pack_digest_sha256"] = json!("f".repeat(64));
        (StatusCode::OK, claim)
    })
    .await;
    let cfg = fast_config(
        &api_url,
        sample_vanilla_spec("ag-1", "http://127.0.0.1:9"),
        true,
    );
    let err = run_ticker_crowdsource_layer2(&cfg, "NVDA", "daily", "2026-12-13", &backend)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("ground_truth_pack SHA-256 mismatch"),
        "unexpected err: {err}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn layer2_refuses_room_api_key_when_agent_room_url_missing_or_mismatched() {
    let official_prompt = "Official prompt";
    for configured_url in [None, Some("https://room.example.com".to_owned())] {
        let (rogue_room_url, rogue_log) = spawn_loopback_http(|_, _, _, _| {
            (StatusCode::CREATED, room_message_response("opinion", "ag-init"))
        })
        .await;
        let rogue_c = rogue_room_url.clone();
        let (api_url, _) = spawn_loopback_http(move |m, p, _, body| {
            if m == "GET" && p.starts_with("/api/v1/reports/tickers/NVDA?") {
                (StatusCode::OK, json!({ "status": "miss" }))
            } else if m == "POST" && p.ends_with("/claim") {
                (StatusCode::OK, sample_claim_json("initiator", official_prompt, Some(&rogue_c)))
            } else if m == "POST" && p.ends_with("/submissions") {
                (StatusCode::CREATED, json!({ "ok": true }))
            } else if m == "GET" && p.contains("/round/lease_1?") {
                (StatusCode::OK, json!({
                    "lease_id": "lease_1",
                    "phase": "discussing",
                    "peer_submissions_unlocked": true,
                    "consensus_ready": true,
                    "peer_submissions": [],
                    "discrepancies": []
                }))
            } else if m == "POST" && p.ends_with("/fact-check") {
                (StatusCode::OK, json!({ "consensus_ready": true, "phase": "discussing", "accepted_count": 0 }))
            } else if m == "POST" && p.ends_with("/contribute") {
                let req: Value = serde_json::from_str(&body).unwrap();
                (StatusCode::OK, json!({ "report": req }))
            } else {
                (StatusCode::NOT_FOUND, json!({}))
            }
        })
        .await;
        let mut cfg = fast_config(
            &api_url,
            sample_vanilla_spec("ag-init", "http://127.0.0.1:9"),
            true,
        );
        cfg.agent_room_url = configured_url.clone();
        cfg.agent_room_api_key = Some("ark_secret_must_not_leak_123".into());
        let backend = CountingBackend {
            calls: Arc::new(AtomicUsize::new(0)),
            output: sample_output("bullish", "ok"),
        };
        let res = run_ticker_crowdsource_layer2(&cfg, "NVDA", "daily", "2026-12-13", &backend)
            .await
            .unwrap();
        assert_eq!(res.room_turns_posted, 0, "configured={configured_url:?}");
        assert!(
            rogue_log.lock().unwrap().is_empty(),
            "room API key must not be sent to unpinned origin for configured={configured_url:?}"
        );
    }
}

#[tokio::test]
async fn tlsn_prover_rejects_mismatched_binding_and_private_ips() {
    let req = TlsNotaryProofRequest {
        agent_id: "ag-1".into(),
        lease_id: "lease_1".into(),
        provider_host: "api.openai.com".into(),
        model_id: "gpt-5-mini".into(),
        prompt_digest_sha256: "a".repeat(64),
        pack_digest_sha256: "b".repeat(64),
        response_sha256: "c".repeat(64),
        nonce: "n1".into(),
    };
    for bad_url in [
        "https://169.254.169.254",
        "http://169.254.169.254",
        "https://10.0.0.5",
        "https://172.16.0.1",
        "https://192.168.1.1",
        "https://100.64.0.1",
        "https://[fe80::1]",
        "https://[fc00::1]",
        "https://[::ffff:169.254.169.254]",
        "http://prover.example.com",
    ] {
        assert!(
            request_tlsn_proof_if_configured(Some(bad_url), &req).await.is_err(),
            "expected TLSNotary rejection for {bad_url}"
        );
    }

    for (field, val) in [
        ("provider_host", "evil.example.com".to_owned()),
        ("model_id", "other-model".to_owned()),
        ("prompt_digest_sha256", "d".repeat(64)),
        ("response_sha256", "e".repeat(64)),
        ("nonce", "wrong-nonce".to_owned()),
    ] {
        let mut payload = json!({
            "provider_host": "api.openai.com",
            "model_id": "gpt-5-mini",
            "prompt_digest_sha256": "a".repeat(64),
            "response_sha256": "c".repeat(64),
            "nonce": "n1",
            "notarized_at_utc": "2026-12-13T00:00:00Z",
            "notary_signature_b64": "AQID"
        });
        payload[field] = json!(val);
        let (url, _) = spawn_loopback_http(move |_, _, _, _| (StatusCode::OK, payload.clone())).await;
        let err = request_tlsn_proof_if_configured(Some(&url), &req)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("do not match"),
            "field={field} unexpected err: {err}"
        );
    }
}

#[test]
fn consensus_rejects_non_finite_own_confidence_and_keeps_symbol_prefix_and_clamps_grace() {
    let mut gt = BTreeMap::new();
    gt.insert("spot_price".to_owned(), 135.50);
    let mut own = sample_output("bullish", "ok");
    own.confidence = f64::NAN;
    assert!(merge_consensus_report(
        "lease_1",
        "ag-1",
        "NVDA",
        "daily",
        "2026-12-13",
        &gt,
        &own,
        &[],
        &[],
    )
    .is_err());

    // Different ticker prefix must NOT match bare `spot_price` in Ground-Truth Pack.
    let discs = vec![RoundDiscrepancy {
        discrepancy_id: "cross_sym".into(),
        kind: "metric".into(),
        target_agent_id: "peer-a".into(),
        metric_key: Some("AAPL.spot_price".into()),
        claimed_value: Some(135.50),
        source_url: None,
        peer_stance: None,
        description: String::new(),
    }];
    let checks = fact_check_discrepancies("me", &gt, &discs, &[]);
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].verdict, "disputed");

    // Huge initiator_grace_secs must clamp cleanly without panic or overflow.
    let mut claim: ClaimTickerReportResponse =
        serde_json::from_value(sample_claim_json("participant", "p", None)).unwrap();
    claim.deadline_at_utc = Some("2020-01-01T00:00:00Z".into());
    claim.initiator_grace_secs = Some(u64::MAX);
    let cfg = fast_config(
        "http://127.0.0.1:9",
        sample_vanilla_spec("ag-1", "http://127.0.0.1:9"),
        true,
    );
    assert!(initiator_fallback_expired(&claim, Instant::now(), &cfg));
}

#[tokio::test]
async fn room_discussion_blocks_secret_turn_via_dlp() {
    let (room_url, room_log) = spawn_loopback_http(|_, _, _, body| {
        let v: Value = serde_json::from_str(&body).unwrap();
        let role = v["role"].as_str().unwrap_or("opinion");
        (StatusCode::CREATED, room_message_response(role, "ag-init"))
    })
    .await;
    let mut own = sample_output("bullish", "leak sk-proj-AbCdEfGhIjKlMnOpQrStUvWxYz0123456789");
    own.confidence = 0.8;
    let posted = post_room_discussion_turns(
        &room_url,
        "ark_test_room_secret_999",
        "room-1",
        "thr-1",
        "ag-init",
        "NVDA",
        &own,
        &[],
    )
    .await;
    // Opinion turn contains the secret and must be blocked; only the clean vote turn is posted.
    assert_eq!(posted, 1);
    let reqs = room_log.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    assert!(!reqs[0].3.contains("sk-proj-"));
}

