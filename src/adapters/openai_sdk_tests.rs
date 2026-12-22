use super::*;
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::convert::Infallible;
use std::sync::atomic::AtomicU64;
use std::sync::Mutex;
use tokio::net::TcpListener;
use tracing::instrument::WithSubscriber;

struct VecVisitor<'a>(&'a mut Vec<String>);

impl tracing::field::Visit for VecVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push(format!("{}={:?}", field.name(), value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.push(format!("{}={}", field.name(), value));
    }
}

struct CapturingSubscriber {
    events: Arc<Mutex<Vec<String>>>,
    next_id: AtomicU64,
}

impl CapturingSubscriber {
    fn new() -> (Arc<Self>, Arc<Mutex<Vec<String>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sub = Arc::new(Self {
            events: Arc::clone(&events),
            next_id: AtomicU64::new(1),
        });
        (sub, events)
    }
}

impl tracing::Subscriber for CapturingSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(self.next_id.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Vec::new();
        event.record(&mut VecVisitor(&mut fields));
        let line = format!(
            "{}:{}: {}",
            event.metadata().level(),
            event.metadata().target(),
            fields.join(" ")
        );
        self.events.lock().unwrap().push(line);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

async fn spawn_capturing_chat_server<F>(handler: F) -> String
where
    F: Fn(Value) -> (StatusCode, Vec<(&'static str, String)>, Vec<u8>) + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let handler = Arc::clone(&handler);
                    async move {
                        let bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        let body_json: Value =
                            serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                        let (status, headers, body) = handler(body_json);
                        let mut builder = Response::builder().status(status);
                        for (k, v) in headers {
                            builder = builder.header(k, v);
                        }
                        Ok::<_, Infallible>(builder.body(Full::new(Bytes::from(body))).unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });
    format!("http://{addr}/v1")
}

async fn spawn_chat_server<F>(handler: F) -> String
where
    F: Fn() -> (StatusCode, Vec<(&'static str, String)>, Vec<u8>) + Send + Sync + 'static,
{
    spawn_capturing_chat_server(move |_body| handler()).await
}

#[test]
fn validate_api_key_rejects_empty_control_and_non_header_bytes() {
    assert!(validate_api_key_header("   ").is_err());
    assert!(validate_api_key_header("\nsk-valid").is_err());
    assert!(validate_api_key_header("\u{0085}sk-valid").is_err());
    assert!(validate_api_key_header("\u{00a0}sk-valid").is_err());
    assert!(validate_api_key_header("sk-bad\nkey").is_err());
    assert!(validate_api_key_header("sk-bad\x7fkey").is_err());
    assert!(validate_api_key_header("sk-bad key").is_err());
    assert!(validate_api_key_header("sk-caf\u{00e9}").is_err());
    assert_eq!(
        validate_api_key_header("  sk-valid-123  ").unwrap(),
        "sk-valid-123"
    );
}

#[tokio::test]
async fn sdk_base_url_rejects_control_chars_whitespace_query_fragment_bare_at_and_port_zero() {
    use crate::adapters::openai::{validate_openai_base_url, OpenAiCompatibleAdapter};
    use crate::crowdsource_report::backends::OpenAiVanillaBackend;
    use crate::deep_analysis_worker::OpenAiAnalysisExecutor;

    let bad_urls = [
        "\nhttps://api.openai.com/v1",
        "\u{0085}https://api.openai.com/v1",
        "\u{00a0}https://api.openai.com/v1",
        " https://api.openai.com/v1",
        "https://api.openai.com\n/v1",
        "https://api.openai.com/v 1",
        "https://api.openai.com\\v1",
        "https://api.openai.com/v1?foo=bar",
        "https://api.openai.com/v1#frag",
        "https://@api.openai.com/v1",
        "https:@api.openai.com/v1",
        "https:/@api.openai.com/v1",
        "https:///api.openai.com/v1",
        "https://user:pass@api.openai.com/v1",
        "https://api.openai.com:0/v1",
        "http://api.openai.com/v1",
    ];
    for bad in bad_urls {
        assert!(
            validate_openai_base_url(bad).is_err(),
            "validate_openai_base_url({bad})"
        );
        assert!(
            OpenAiCompatibleAdapter::new(bad, "gpt-4.1", "sk-test").is_err(),
            "OpenAiCompatibleAdapter({bad})"
        );
        assert!(
            OpenAiAnalysisExecutor::new(bad, "gpt-4.1", "sk-test").is_err(),
            "OpenAiAnalysisExecutor({bad})"
        );
        assert!(
            OpenAiVanillaBackend::new(bad, "gpt-4.1", "sk-test").is_err(),
            "OpenAiVanillaBackend({bad})"
        );
        let sdk_err = execute_chat_completion_via_sdk(
            bad,
            "sk-test",
            Duration::from_secs(5),
            &json!({"model": "gpt-4.1", "messages": []}),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(sdk_err, SdkCallError::Configuration(_)),
            "execute_chat_completion_via_sdk({bad}) -> {sdk_err:?}"
        );
    }

    // OpenAiVanillaBackend strictly enforces 127.0.0.1 in #[cfg(test)], rejecting http://localhost.
    assert!(OpenAiVanillaBackend::new("http://localhost:8080/v1", "gpt-4.1", "sk-test").is_err());
    assert!(OpenAiVanillaBackend::new("http://127.0.0.1:8080/v1", "gpt-4.1", "sk-test").is_ok());
}

#[tokio::test]
async fn sdk_helper_does_not_follow_redirects() {
    let target_base = spawn_chat_server(|| {
        (
            StatusCode::OK,
            vec![("content-type", "application/json".to_owned())],
            br#"{"choices":[]}"#.to_vec(),
        )
    })
    .await;
    let redirect_target = format!("{target_base}/chat/completions");
    let redirect_base = spawn_chat_server(move || {
        (
            StatusCode::TEMPORARY_REDIRECT,
            vec![("location", redirect_target.clone())],
            b"redirecting".to_vec(),
        )
    })
    .await;

    let err = execute_chat_completion_via_sdk(
        &redirect_base,
        "sk-test-key",
        Duration::from_secs(5),
        &json!({"model": "gpt-5-mini", "messages": [{"role": "user", "content": "hi"}]}),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SdkCallError::HttpStatus { status: 307, .. }));
}

#[tokio::test]
async fn sdk_helper_rejects_oversized_response_and_recovers_non_json_429() {
    let secret = "sk-canary-sdk-99887766";
    let big_base = spawn_chat_server(|| {
        (
            StatusCode::OK,
            vec![("content-type", "application/json".to_owned())],
            vec![b'a'; MAX_LLM_RESPONSE_BYTES + 128],
        )
    })
    .await;
    let err = execute_chat_completion_via_sdk(
        &big_base,
        secret,
        Duration::from_secs(5),
        &json!({"model": "gpt-5-mini", "messages": []}),
    )
    .await
    .unwrap_err();
    assert_eq!(err, SdkCallError::ResponseTooLarge);

    let rate_base = spawn_chat_server(move || {
        (
            StatusCode::TOO_MANY_REQUESTS,
            vec![("content-type", "text/plain".to_owned())],
            format!("rate limited for key {secret}").into_bytes(),
        )
    })
    .await;
    let err = execute_chat_completion_via_sdk(
        &rate_base,
        secret,
        Duration::from_secs(5),
        &json!({"model": "gpt-5-mini", "messages": []}),
    )
    .await
    .unwrap_err();
    match err {
        SdkCallError::HttpStatus { status, body } => {
            assert_eq!(status, 429);
            assert!(!body.contains(secret));
        }
        other => panic!("expected HttpStatus 429, got {other:?}"),
    }
}

#[tokio::test]
async fn sdk_non_2xx_and_non_json_2xx_suppress_raw_body_tracing_and_redact_secret_and_url() {
    let secret = concat!("sk-", "canary-trace-", "111111");
    let base_500_holder = Arc::new(Mutex::new(String::new()));
    let base_500_clone = Arc::clone(&base_500_holder);
    let base_500 = spawn_chat_server(move || {
        let echoed_url = base_500_clone.lock().unwrap().clone();
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            vec![("content-type", "text/plain".to_owned())],
            format!("server error key={secret} url={echoed_url}").into_bytes(),
        )
    })
    .await;
    *base_500_holder.lock().unwrap() = base_500.clone();

    let html_200_holder = Arc::new(Mutex::new(String::new()));
    let html_200_clone = Arc::clone(&html_200_holder);
    let html_200 = spawn_chat_server(move || {
        let echoed_url = html_200_clone.lock().unwrap().clone();
        (
            StatusCode::OK,
            vec![("content-type", "text/html".to_owned())],
            format!("<html>gateway key={secret} url={echoed_url}</html>").into_bytes(),
        )
    })
    .await;
    *html_200_holder.lock().unwrap() = html_200.clone();

    let big_err_base = spawn_chat_server(move || {
        let mut payload = format!("key={secret} ").into_bytes();
        payload.resize(MAX_LLM_ERROR_BODY_BYTES + 4096, b'X');
        (
            StatusCode::BAD_GATEWAY,
            vec![("content-type", "text/plain".to_owned())],
            payload,
        )
    })
    .await;

    let bad_num_200 = spawn_chat_server(move || {
        (
            StatusCode::OK,
            vec![("content-type", "application/json".to_owned())],
            b"1e9999".to_vec(),
        )
    })
    .await;

    let deep_nest_200 = spawn_chat_server(move || {
        let nested = format!("{}1{}", "[".repeat(130), "]".repeat(130));
        (
            StatusCode::OK,
            vec![("content-type", "application/json".to_owned())],
            nested.into_bytes(),
        )
    })
    .await;

    let (sub, captured) = CapturingSubscriber::new();
    async {
        let err_500 = execute_chat_completion_via_sdk(
            &base_500,
            secret,
            Duration::from_secs(5),
            &json!({"model": "gpt-5-mini", "messages": []}),
        )
        .await
        .unwrap_err();
        match &err_500 {
            SdkCallError::HttpStatus { status, body } => {
                assert_eq!(*status, 500);
                assert!(!body.contains(secret));
                assert!(!body.contains(&base_500));
                assert!(body.contains("[REDACTED_URL]"));
            }
            other => panic!("expected HttpStatus 500, got {other:?}"),
        }

        let err_parse = execute_chat_completion_via_sdk(
            &html_200,
            secret,
            Duration::from_secs(5),
            &json!({"model": "gpt-5-mini", "messages": []}),
        )
        .await
        .unwrap_err();
        assert!(matches!(err_parse, SdkCallError::Parse(_)));

        for bad_json_base in [&bad_num_200, &deep_nest_200] {
            let err_bad = execute_chat_completion_via_sdk(
                bad_json_base,
                secret,
                Duration::from_secs(5),
                &json!({"model": "gpt-5-mini", "messages": []}),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err_bad, SdkCallError::Parse(_)),
                "expected Parse for {bad_json_base}, got {err_bad:?}"
            );
        }

        let err_big = execute_chat_completion_via_sdk(
            &big_err_base,
            secret,
            Duration::from_secs(5),
            &json!({"model": "gpt-5-mini", "messages": []}),
        )
        .await
        .unwrap_err();
        match err_big {
            SdkCallError::HttpStatus { status, body } => {
                assert_eq!(status, 502);
                assert!(!body.contains(secret));
                assert!(body.ends_with("... [truncated]"));
                assert!(body.len() <= MAX_LLM_ERROR_BODY_BYTES + 64);
            }
            other => panic!("expected HttpStatus 502, got {other:?}"),
        }
    }
    .with_subscriber(sub)
    .await;

    let logs = captured.lock().unwrap().join("\n");
    assert!(!logs.contains(secret), "secret leaked to tracing: {logs}");
    assert!(
        !logs.contains(&base_500),
        "500 base_url leaked to tracing: {logs}"
    );
    assert!(
        !logs.contains(&html_200),
        "200 html base_url leaked to tracing: {logs}"
    );
    assert!(
        !logs.contains("OPENAI_ADMIN_KEY"),
        "unexpected ambient env warning: {logs}"
    );
}

#[tokio::test]
async fn sdk_zero_timeout_is_clamped_to_minimum_one_millisecond() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((_stream, _)) = listener.accept().await {
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
    });

    let err = execute_chat_completion_via_sdk(
        &format!("http://{addr}/v1"),
        "sk-test-timeout",
        Duration::from_millis(0),
        &json!({"model": "gpt-5-mini", "messages": []}),
    )
    .await
    .unwrap_err();
    assert_eq!(err, SdkCallError::Timeout);
}

#[tokio::test]
async fn vanilla_backend_redacts_secret_and_url_on_http_error() {
    use crate::crowdsource_report::backends::{
        OpenAiVanillaBackend, TickerResearchBackend, TickerResearchInput,
    };

    let secret = concat!("sk-", "canary-vanilla-", "111111");
    let base_holder = Arc::new(Mutex::new(String::new()));
    let base_clone = Arc::clone(&base_holder);
    let err_base = spawn_chat_server(move || {
        let url_echo = base_clone.lock().unwrap().clone();
        (
            StatusCode::BAD_REQUEST,
            vec![("content-type", "application/json".to_owned())],
            serde_json::to_vec(&json!({
                "error": { "message": format!("bad {secret} at {url_echo}") }
            }))
            .unwrap(),
        )
    })
    .await;
    *base_holder.lock().unwrap() = err_base.clone();

    let backend = OpenAiVanillaBackend::new(&err_base, "gpt-4.1", secret).unwrap();
    let input = TickerResearchInput {
        symbol: "AAPL".to_owned(),
        cadence: "daily".to_owned(),
        report_date: "2026-12-15".to_owned(),
        official_prompt_template: "system".to_owned(),
        ground_truth_pack: json!({ "spot_price": 220.0 }),
        ground_truth_pack_json: r#"{"spot_price":220.0}"#.to_owned(),
    };
    let err_msg = backend.research(&input).await.unwrap_err().to_string();
    assert!(err_msg.contains("HTTP 400"), "err_msg={err_msg}");
    assert!(
        !err_msg.contains("HTTP 400: 400"),
        "duplicate status in {err_msg}"
    );
    assert!(!err_msg.contains(secret), "secret leaked in {err_msg}");
    assert!(!err_msg.contains(&err_base), "url leaked in {err_msg}");
}

#[tokio::test]
async fn deep_analysis_executor_uses_sdk_and_redacts_secret_on_error() {
    use crate::deep_analysis_worker::{AnalysisExecutor, OpenAiAnalysisExecutor};
    use crate::quantvibe_client::AnalysisTaskEnvelope;
    use tokio::sync::mpsc;

    let secret = "sk-canary-analysis-445566";
    let ok_base = spawn_chat_server(|| {
        let content = json!({
            "verdict": "BUY",
            "conviction": 78.0,
            "fair_value_base": 150.0,
            "markdown_report": "Grounded deep analysis report."
        })
        .to_string();
        (
            StatusCode::OK,
            vec![("content-type", "application/json".to_owned())],
            serde_json::to_vec(&json!({
                "model": "gpt-5-mini",
                "choices": [{ "message": { "content": content }, "finish_reason": "stop" }],
                "usage": { "prompt_tokens": 120, "completion_tokens": 30 }
            }))
            .unwrap(),
        )
    })
    .await;

    let task = AnalysisTaskEnvelope {
        job_id: "job-1".to_owned(),
        symbol: "NVDA".to_owned(),
        analysis_date_utc: "2026-12-15".to_owned(),
        analysis_type: "equity_deep".to_owned(),
        prompt_version: "v1".to_owned(),
        system_prompt: "system".to_owned(),
        user_prompt: "user".to_owned(),
        evidence_pack_json: r#"{"spot_price":120.0}"#.to_owned(),
        prompt_sha256: "deadbeef".to_owned(),
        task_nonce: "nonce-1".to_owned(),
        server_task_mac: "mac-1".to_owned(),
        issued_at_utc: "2026-12-15T00:00:00Z".to_owned(),
        expires_at_utc: "2026-12-15T01:00:00Z".to_owned(),
    };

    let exec = OpenAiAnalysisExecutor::new(&ok_base, "gpt-5-mini", secret).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let result = exec.execute(&task, tx).await.unwrap();
    assert_eq!(result.model_id, "gpt-5-mini");
    assert_eq!(result.verdict, "BUY");
    assert_eq!(result.input_tokens, Some(120));
    assert!(rx.recv().await.is_some());

    let err_base = spawn_chat_server(move || {
        (
            StatusCode::UNAUTHORIZED,
            vec![("content-type", "application/json".to_owned())],
            serde_json::to_vec(&json!({ "error": format!("bad {secret}") })).unwrap(),
        )
    })
    .await;
    let err_exec = OpenAiAnalysisExecutor::new(&err_base, "gpt-5-mini", secret).unwrap();
    let (tx_err, _) = mpsc::channel(4);
    let err_msg = err_exec
        .execute(&task, tx_err)
        .await
        .unwrap_err()
        .to_string();
    assert!(err_msg.contains("HTTP 401"));
    assert!(!err_msg.contains(secret));
}

#[tokio::test]
async fn openai_adapter_400_fallback_drops_response_format_and_temperature() {
    use crate::adapters::openai::OpenAiCompatibleAdapter;
    use crate::adapters::{CycleContext, DecisionAdapter};
    use crate::decimal::FixedDecimal;
    use crate::risk::{AccountSnapshot, RiskPolicy};
    use crate::templates::{compute_content_sha256, ParsedTemplate};
    use std::collections::BTreeMap;

    let sent = Arc::new(Mutex::new(Vec::<Value>::new()));
    let sent_ref = Arc::clone(&sent);
    let base_url = spawn_capturing_chat_server(move |body| {
        let mut guard = sent_ref.lock().unwrap();
        let attempt = guard.len();
        guard.push(body);
        drop(guard);

        if attempt == 0 {
            (
                StatusCode::BAD_REQUEST,
                vec![("content-type", "application/json".to_owned())],
                serde_json::to_vec(&json!({
                    "error": {
                        "message": "unsupported response_format json_object and temperature"
                    }
                }))
                .unwrap(),
            )
        } else {
            let content = json!({
                "orders": [],
                "cited_metrics": {},
                "run_analysis": {
                    "schema_version": 1,
                    "decision_mode": "openai_compatible"
                }
            })
            .to_string();
            (
                StatusCode::OK,
                vec![("content-type", "application/json".to_owned())],
                serde_json::to_vec(&json!({
                    "choices": [{ "message": { "content": content } }]
                }))
                .unwrap(),
            )
        }
    })
    .await;

    let ctx = CycleContext {
        run_id: "run-oai-fallback".to_owned(),
        agent_id: "ag-oai".to_owned(),
        template: ParsedTemplate {
            slug: "test".to_owned(),
            name: "Test".to_owned(),
            summary: "Test".to_owned(),
            category: "value".to_owned(),
            version: "1.0.0".to_owned(),
            recommended_adapter: crate::config::AdapterKind::OpenAiCompatible,
            risk_profile: Default::default(),
            required_mcp_tools: vec![],
            body_markdown: "Check SPY.".to_owned(),
            raw_markdown: "Check SPY.".to_owned(),
            content_sha256: compute_content_sha256("Check SPY."),
        },
        account: AccountSnapshot {
            as_of_utc: "2026-12-05T12:00:00Z".to_owned(),
            equity_nav: FixedDecimal::from_str_exact("100000").unwrap(),
            cash: FixedDecimal::from_str_exact("100000").unwrap(),
            buying_power: FixedDecimal::from_str_exact("100000").unwrap(),
            last_equity: FixedDecimal::from_str_exact("100000").unwrap(),
            ..Default::default()
        },
        open_orders: vec![],
        quotes: BTreeMap::new(),
        ground_truth: BTreeMap::new(),
        desk_cards: BTreeMap::new(),
        symbols: vec!["SPY".to_owned()],
        benchmark_symbol: "SPY".to_owned(),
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
    };

    let adapter = OpenAiCompatibleAdapter::new(&base_url, "gpt-4.1", "sk-test").unwrap();
    let decision = adapter.decide(&ctx).await.unwrap();
    assert_eq!(decision.run_analysis.decision_mode, "openai_compatible");

    let guard = sent.lock().unwrap();
    assert_eq!(guard.len(), 2);
    assert!(guard[0].get("response_format").is_some());
    assert!(guard[0].get("temperature").is_some());
    assert!(guard[1].get("response_format").is_none());
    assert!(guard[1].get("temperature").is_none());
}
