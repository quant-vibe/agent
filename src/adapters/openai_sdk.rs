//! Canonical OpenAI-compatible chat-completion transport built on `async-openai`.
//!
//! All raw LLM `/chat/completions` callers share this single helper so HTTP
//! hardening (no redirects, no proxy, bounded response read, explicit timeouts,
//! header-safe API key validation, and secret scrubbing) is enforced uniformly.

use crate::dlp::redact_secrets;
use async_openai::{
    config::OpenAIConfig, error::OpenAIError, middleware::HttpRequestFactory, Client,
};
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tower::Service;

pub(crate) const MAX_LLM_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;

static SHARED_SDK_HTTP_CLIENT: OnceLock<Result<reqwest_013::Client, String>> = OnceLock::new();

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SdkCallError {
    Configuration(String),
    HttpStatus { status: u16, body: String },
    Timeout,
    Transport(String),
    ResponseTooLarge,
    Parse(String),
}

impl std::fmt::Display for SdkCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Configuration(msg) => write!(f, "OpenAI configuration error: {msg}"),
            Self::HttpStatus { status, body } => write!(f, "HTTP {status}: {body}"),
            Self::Timeout => write!(f, "OpenAI request timed out"),
            Self::Transport(msg) => write!(f, "OpenAI transport error: {msg}"),
            Self::ResponseTooLarge => {
                write!(f, "OpenAI-compatible response exceeded 8 MiB limit")
            }
            Self::Parse(msg) => write!(f, "OpenAI response parse error: {msg}"),
        }
    }
}

impl std::error::Error for SdkCallError {}

/// Validate and normalize an API key so `OpenAIConfig` header construction cannot fail or panic.
pub(crate) fn validate_api_key_header(api_key: &str) -> Result<String, String> {
    let trimmed = api_key.trim();
    if trimmed.is_empty() {
        return Err("OPENAI_API_KEY cannot be empty".to_owned());
    }
    if trimmed.chars().any(char::is_control) {
        return Err("OPENAI_API_KEY cannot contain control characters".to_owned());
    }
    let bearer = format!("Bearer {trimmed}");
    reqwest_013::header::HeaderValue::from_str(&bearer)
        .map_err(|_| "OPENAI_API_KEY contains invalid HTTP header bytes".to_owned())?;
    Ok(trimmed.to_owned())
}

/// Scrub secrets (and optionally the upstream base URL) from diagnostic error strings.
pub(crate) fn scrub_llm_text(raw: &str, api_key: &str, base_url: Option<&str>) -> String {
    let mut scrubbed = redact_secrets(raw, &[api_key]);
    let trimmed_key = api_key.trim();
    if !trimmed_key.is_empty() {
        scrubbed = scrubbed.replace(trimmed_key, "[REDACTED]");
    }
    if let Some(url) = base_url {
        let clean = url.trim().trim_end_matches('/');
        if !clean.is_empty() {
            scrubbed = scrubbed.replace(clean, "[REDACTED_URL]");
        }
    }
    scrubbed
}

fn shared_http_client() -> Result<&'static reqwest_013::Client, SdkCallError> {
    let res = SHARED_SDK_HTTP_CLIENT.get_or_init(|| {
        reqwest_013::Client::builder()
            .redirect(reqwest_013::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
            .user_agent(concat!("quant-agent/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("failed to build OpenAI SDK HTTP client: {e}"))
    });
    res.as_ref()
        .map_err(|msg| SdkCallError::Configuration(msg.clone()))
}

#[derive(Clone)]
struct HardenedChatService {
    http_client: reqwest_013::Client,
    timeout: Duration,
    max_response_bytes: usize,
    last_status: Arc<AtomicU16>,
    response_too_large: Arc<AtomicBool>,
}

impl Service<HttpRequestFactory> for HardenedChatService {
    type Response = reqwest_013::Response;
    type Error = OpenAIError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, factory: HttpRequestFactory) -> Self::Future {
        let http_client = self.http_client.clone();
        let timeout = self.timeout;
        let max_response_bytes = self.max_response_bytes;
        let last_status = Arc::clone(&self.last_status);
        let response_too_large = Arc::clone(&self.response_too_large);

        Box::pin(async move {
            let mut req = factory.build().await?;
            *req.timeout_mut() = Some(timeout);

            let mut resp = http_client
                .execute(req)
                .await
                .map_err(OpenAIError::Reqwest)?;
            let status = resp.status();
            last_status.store(status.as_u16(), Ordering::Relaxed);

            if resp
                .content_length()
                .is_some_and(|len| len > max_response_bytes as u64)
            {
                response_too_large.store(true, Ordering::Relaxed);
                return Err(OpenAIError::InvalidArgument(
                    "OpenAI-compatible response exceeded 8 MiB limit".to_owned(),
                ));
            }

            let headers = resp.headers().clone();
            let mut buf = Vec::new();
            while let Some(chunk) = resp.chunk().await.map_err(OpenAIError::Reqwest)? {
                if buf.len().saturating_add(chunk.len()) > max_response_bytes {
                    response_too_large.store(true, Ordering::Relaxed);
                    return Err(OpenAIError::InvalidArgument(
                        "OpenAI-compatible response exceeded 8 MiB limit".to_owned(),
                    ));
                }
                buf.extend_from_slice(&chunk);
            }

            let mut builder = http::Response::builder().status(status);
            if let Some(hdrs) = builder.headers_mut() {
                hdrs.extend(headers);
            }
            let http_resp = builder.body(buf).map_err(|e| {
                OpenAIError::InvalidArgument(format!("failed to reconstruct HTTP response: {e}"))
            })?;
            Ok(reqwest_013::Response::from(http_resp))
        })
    }
}

fn map_openai_error(
    err: OpenAIError,
    api_key: &str,
    base_url: &str,
    last_status: &AtomicU16,
    response_too_large: &AtomicBool,
) -> SdkCallError {
    if response_too_large.load(Ordering::Relaxed) {
        return SdkCallError::ResponseTooLarge;
    }

    let status = last_status.load(Ordering::Relaxed);
    match err {
        OpenAIError::Reqwest(e) => {
            if e.is_timeout() {
                SdkCallError::Timeout
            } else {
                SdkCallError::Transport(scrub_llm_text(
                    &e.without_url().to_string(),
                    api_key,
                    Some(base_url),
                ))
            }
        }
        OpenAIError::ApiError(api_err) => {
            let body = scrub_llm_text(&api_err.to_string(), api_key, None);
            if status != 0 && !(200..300).contains(&status) {
                SdkCallError::HttpStatus { status, body }
            } else {
                SdkCallError::Parse(body)
            }
        }
        OpenAIError::JSONDeserialize(de_err, raw_body) => {
            if status != 0 && !(200..300).contains(&status) {
                SdkCallError::HttpStatus {
                    status,
                    body: scrub_llm_text(&raw_body, api_key, None),
                }
            } else {
                SdkCallError::Parse(scrub_llm_text(&de_err.to_string(), api_key, None))
            }
        }
        other => {
            let msg = scrub_llm_text(&other.to_string(), api_key, Some(base_url));
            if status != 0 && !(200..300).contains(&status) {
                SdkCallError::HttpStatus { status, body: msg }
            } else {
                SdkCallError::Transport(msg)
            }
        }
    }
}

/// Execute a single OpenAI-compatible `POST {base_url}/chat/completions` call via `async-openai`.
pub(crate) async fn execute_chat_completion_via_sdk(
    base_url: &str,
    api_key: &str,
    timeout: Duration,
    request_body: &Value,
) -> Result<Value, SdkCallError> {
    let http_client = shared_http_client()?.clone();
    let clean_base = base_url.trim().trim_end_matches('/');
    let clean_key = validate_api_key_header(api_key).map_err(SdkCallError::Configuration)?;

    let config = OpenAIConfig::new()
        .with_org_id("")
        .with_project_id("")
        .with_api_base(clean_base)
        .with_api_key(&clean_key);

    let last_status = Arc::new(AtomicU16::new(0));
    let response_too_large = Arc::new(AtomicBool::new(false));
    let service = HardenedChatService {
        http_client: http_client.clone(),
        timeout,
        max_response_bytes: MAX_LLM_RESPONSE_BYTES,
        last_status: Arc::clone(&last_status),
        response_too_large: Arc::clone(&response_too_large),
    };

    let client = Client::build(http_client, config).with_http_service(service);
    client
        .chat()
        .create_byot::<&Value, Value>(request_body)
        .await
        .map_err(|err| {
            map_openai_error(
                err,
                &clean_key,
                clean_base,
                &last_status,
                &response_too_large,
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use serde_json::json;
    use std::convert::Infallible;
    use std::sync::Mutex;
    use tokio::net::TcpListener;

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
        assert!(validate_api_key_header("sk-bad\nkey").is_err());
        assert!(validate_api_key_header("sk-bad\x7fkey").is_err());
        assert_eq!(
            validate_api_key_header("  sk-valid-123  ").unwrap(),
            "sk-valid-123"
        );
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
}
