//! Canonical OpenAI-compatible chat-completion transport built on `async-openai`.
//!
//! All raw LLM `/chat/completions` callers share this single helper so HTTP
//! hardening (no redirects, no proxy, bounded response read, explicit timeouts,
//! header-safe API key validation, and secret scrubbing) is enforced uniformly.

use crate::dlp::redact_secrets;
use crate::quantvibe_client::is_loopback_host;
use async_openai::{config::Config, error::OpenAIError, middleware::HttpRequestFactory, Client};
use reqwest_013::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use secrecy::SecretString;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tower::Service;
use url::Url;

pub(crate) const MAX_LLM_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_LLM_ERROR_BODY_BYTES: usize = 64 * 1024;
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

/// Validate and normalize an API key so `SdkConfig` header construction cannot fail or panic.
pub(crate) fn validate_api_key_header(api_key: &str) -> Result<String, String> {
    if api_key.bytes().any(|b| b <= 0x1f || b >= 0x7f) {
        return Err("OPENAI_API_KEY cannot contain control or non-ASCII characters".to_owned());
    }
    let trimmed = api_key.trim();
    if trimmed.is_empty() {
        return Err("OPENAI_API_KEY cannot be empty".to_owned());
    }
    if trimmed.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err("OPENAI_API_KEY cannot contain whitespace or non-ASCII characters".to_owned());
    }
    let bearer = format!("Bearer {trimmed}");
    HeaderValue::from_str(&bearer)
        .map_err(|_| "OPENAI_API_KEY contains invalid HTTP header bytes".to_owned())?;
    Ok(trimmed.to_owned())
}

/// Validate an OpenAI-compatible base URL with strict pre-trim control-char/whitespace,
/// explicit `http(s)://` scheme prefix, authority, query/fragment, port, and scheme checks.
pub(crate) fn validate_sdk_base_url<F>(
    raw_url: &str,
    label: &str,
    allow_http: F,
) -> Result<Url, String>
where
    F: FnOnce(&Url) -> bool,
{
    if raw_url.bytes().any(|b| b <= 0x20 || b >= 0x7f) {
        return Err(format!(
            "{label} must not contain whitespace, control, or non-ASCII characters"
        ));
    }
    let trimmed = raw_url.trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(format!("{label} is required"));
    }
    if trimmed.contains('\\') || trimmed.contains('?') || trimmed.contains('#') {
        return Err(format!(
            "{label} must not contain backslashes, query, or fragment"
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    let after_scheme = if lower.starts_with("https://") {
        &trimmed["https://".len()..]
    } else if lower.starts_with("http://") {
        &trimmed["http://".len()..]
    } else {
        return Err(format!("{label} must begin with http:// or https://"));
    };
    if after_scheme.is_empty() || after_scheme.starts_with('/') {
        return Err(format!("{label} is missing host authority"));
    }
    let authority = after_scheme.split('/').next().unwrap_or("");
    if authority.contains('@') {
        return Err(format!(
            "{label} must not contain embedded userinfo credentials"
        ));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|e| format!("invalid {label}: {}", redact_secrets(&e.to_string(), &[])))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!(
            "{label} must not contain embedded userinfo credentials"
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(format!("{label} must not contain query or fragment"));
    }
    if parsed.port() == Some(0) {
        return Err(format!("{label} port must be non-zero"));
    }
    let scheme = parsed.scheme().to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(format!("unsupported {label} scheme `{scheme}`"));
    }
    if !allow_http(&parsed) && scheme != "https" {
        return Err(format!(
            "non-loopback {label} requires https:// (plaintext http:// blocked)"
        ));
    }
    Ok(parsed)
}

#[derive(Clone)]
struct SdkConfig {
    api_base: String,
    api_key: SecretString,
    auth_header: HeaderValue,
}

impl SdkConfig {
    fn new(api_base: String, clean_key: String) -> Result<Self, SdkCallError> {
        let mut auth_header = HeaderValue::from_str(&format!("Bearer {clean_key}"))
            .map_err(|_| SdkCallError::Configuration("invalid API key HTTP header".to_owned()))?;
        auth_header.set_sensitive(true);
        Ok(Self {
            api_base,
            api_key: SecretString::from(clean_key),
            auth_header,
        })
    }
}

impl Config for SdkConfig {
    fn headers(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, self.auth_header.clone());
        headers
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.api_base, path)
    }

    fn query(&self) -> Vec<(&str, &str)> {
        Vec::new()
    }

    fn api_base(&self) -> &str {
        &self.api_base
    }

    fn api_key(&self) -> &SecretString {
        &self.api_key
    }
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
    max_error_bytes: usize,
    api_key: String,
    base_url: String,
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
        let timeout = self.timeout.max(Duration::from_millis(1));
        let max_response_bytes = self.max_response_bytes;
        let max_error_bytes = self.max_error_bytes;
        let api_key = self.api_key.clone();
        let base_url = self.base_url.clone();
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

            if !status.is_success() {
                let mut buf = Vec::new();
                let mut truncated = false;
                while let Some(chunk) = resp.chunk().await.map_err(OpenAIError::Reqwest)? {
                    let remaining = max_error_bytes.saturating_sub(buf.len());
                    if remaining == 0 {
                        truncated = true;
                        break;
                    }
                    if chunk.len() > remaining {
                        buf.extend_from_slice(&chunk[..remaining]);
                        truncated = true;
                        break;
                    }
                    buf.extend_from_slice(&chunk);
                }
                let raw_text = String::from_utf8_lossy(&buf);
                let mut body = scrub_llm_text(&raw_text, &api_key, Some(&base_url));
                if truncated {
                    body.push_str("... [truncated]");
                }
                return Err(OpenAIError::Boxed(Box::new(SdkCallError::HttpStatus {
                    status: status.as_u16(),
                    body,
                })));
            }

            if resp
                .content_length()
                .is_some_and(|len| len > max_response_bytes as u64)
            {
                response_too_large.store(true, Ordering::Relaxed);
                return Err(OpenAIError::Boxed(Box::new(SdkCallError::ResponseTooLarge)));
            }

            let headers = resp.headers().clone();
            let mut buf = Vec::new();
            while let Some(chunk) = resp.chunk().await.map_err(OpenAIError::Reqwest)? {
                if buf.len().saturating_add(chunk.len()) > max_response_bytes {
                    response_too_large.store(true, Ordering::Relaxed);
                    return Err(OpenAIError::Boxed(Box::new(SdkCallError::ResponseTooLarge)));
                }
                buf.extend_from_slice(&chunk);
            }

            // Validate 2xx JSON before async-openai deserializes so malformed upstream HTML/text
            // never reaches async-openai's tracing::error! raw-body log path.
            if let Err(de_err) = serde_json::from_slice::<Value>(&buf) {
                let msg = scrub_llm_text(&de_err.to_string(), &api_key, Some(&base_url));
                return Err(OpenAIError::Boxed(Box::new(SdkCallError::Parse(msg))));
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

    if let OpenAIError::Boxed(ref boxed) = err {
        if let Some(sdk_err) = boxed.downcast_ref::<SdkCallError>() {
            return sdk_err.clone();
        }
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
            let body = scrub_llm_text(&api_err.to_string(), api_key, Some(base_url));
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
                    body: scrub_llm_text(&raw_body, api_key, Some(base_url)),
                }
            } else {
                SdkCallError::Parse(scrub_llm_text(&de_err.to_string(), api_key, Some(base_url)))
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
    let parsed_base = validate_sdk_base_url(base_url, "openai_base_url", is_loopback_host)
        .map_err(SdkCallError::Configuration)?;
    let clean_base = parsed_base.as_str().trim_end_matches('/').to_owned();
    let clean_key = validate_api_key_header(api_key).map_err(SdkCallError::Configuration)?;

    let config = SdkConfig::new(clean_base.clone(), clean_key.clone())?;

    let last_status = Arc::new(AtomicU16::new(0));
    let response_too_large = Arc::new(AtomicBool::new(false));
    let service = HardenedChatService {
        http_client: http_client.clone(),
        timeout: timeout.max(Duration::from_millis(1)),
        max_response_bytes: MAX_LLM_RESPONSE_BYTES,
        max_error_bytes: MAX_LLM_ERROR_BODY_BYTES,
        api_key: clean_key.clone(),
        base_url: clean_base.clone(),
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
                &clean_base,
                &last_status,
                &response_too_large,
            )
        })
}

#[cfg(test)]
#[path = "openai_sdk_tests.rs"]
mod tests;
