//! Loopback-only HTTP JSON-RPC 2.0 transport for `ControlledMcpServer`.
//!
//! Serves `POST /api/v1/platform/mcp` and `GET /healthz` strictly on loopback (`127.0.0.1` / `::1`)
//! with constant-time bearer authentication and a 1 MiB request-body limit.

use crate::controlled_mcp::{jsonrpc_error, ControlledMcpServer, DEFAULT_HTTP_MAX_TRACE_ENTRIES};
use crate::fs_safe::canonical_json_bytes;
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use quant_agent::mcp_server::MAX_MCP_LINE_BYTES;
use serde_json::{json, Value};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Semaphore};

const MAX_CONCURRENT_CONNECTIONS: usize = 64;
const ACCEPT_ERROR_BACKOFF_MS: u64 = 50;
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(15);

pub struct LoopbackMcpHandle {
    pub bind_addr: SocketAddr,
    pub mcp_url: String,
    pub shutdown_tx: Option<oneshot::Sender<()>>,
    pub join_handle: tokio::task::JoinHandle<()>,
}

impl LoopbackMcpHandle {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.join_handle.await;
    }
}

pub fn default_loopback_ip() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

pub fn loopback_policy_note() -> &'static str {
    "Controlled MCP HTTP server binds strictly to loopback (127.0.0.1 / ::1) with bearer auth."
}

/// Starts a strictly loopback-only HTTP JSON-RPC 2.0 Controlled Historical MCP server at
/// `POST /api/v1/platform/mcp` (and `GET /healthz`) authenticated by constant-time bearer auth.
pub async fn start_loopback_http_server(
    mcp: Arc<ControlledMcpServer>,
    bind_ip: IpAddr,
    port: u16,
    bearer_token: String,
) -> Result<LoopbackMcpHandle> {
    start_loopback_http_server_with_limits(
        mcp,
        bind_ip,
        port,
        bearer_token,
        MAX_CONCURRENT_CONNECTIONS,
        DEFAULT_READ_TIMEOUT,
    )
    .await
}

pub(crate) async fn start_loopback_http_server_with_limits(
    mcp: Arc<ControlledMcpServer>,
    bind_ip: IpAddr,
    port: u16,
    bearer_token: String,
    max_connections: usize,
    read_timeout: Duration,
) -> Result<LoopbackMcpHandle> {
    ensure!(
        bind_ip.is_loopback(),
        "security policy rejected non-loopback controlled MCP bind address `{bind_ip}`"
    );
    ensure!(
        !bearer_token.trim().is_empty() && !bearer_token.bytes().any(|b| b <= 0x20 || b >= 0x7f),
        "controlled MCP bearer token must be non-empty printable ASCII without whitespace"
    );
    ensure!(
        max_connections >= 1,
        "controlled MCP max_connections must be >= 1"
    );
    mcp.ensure_max_trace_entries(DEFAULT_HTTP_MAX_TRACE_ENTRIES);
    let expected_auth = Arc::new(format!("Bearer {}", bearer_token.trim()));
    let listener = TcpListener::bind(SocketAddr::new(bind_ip, port))
        .await
        .with_context(|| format!("failed binding controlled MCP server to {bind_ip}:{port}"))?;
    let bind_addr = listener.local_addr()?;
    let mcp_url = match bind_addr.ip() {
        IpAddr::V4(_) => format!("http://{}/api/v1/platform/mcp", bind_addr),
        IpAddr::V6(_) => format!(
            "http://[{}]:{}/api/v1/platform/mcp",
            bind_addr.ip(),
            bind_addr.port()
        ),
    };

    let conn_limit = Arc::new(Semaphore::new(max_connections));
    let conn_timeout = read_timeout.saturating_mul(2);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let join_handle = tokio::spawn(async move {
        loop {
            let permit = tokio::select! {
                _ = &mut shutdown_rx => break,
                res = Arc::clone(&conn_limit).acquire_owned() => match res {
                    Ok(p) => p,
                    Err(_) => break,
                },
            };
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accept_res = listener.accept() => {
                    let (stream, _peer) = match accept_res {
                        Ok(pair) => pair,
                        Err(err) => {
                            drop(permit);
                            tracing::warn!(error = %err, "transient controlled MCP accept error; continuing");
                            tokio::select! {
                                _ = &mut shutdown_rx => break,
                                _ = tokio::time::sleep(Duration::from_millis(ACCEPT_ERROR_BACKOFF_MS)) => continue,
                            }
                        }
                    };
                    let mcp_conn = Arc::clone(&mcp);
                    let auth_conn = Arc::clone(&expected_auth);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req| {
                            handle_http_request(
                                req,
                                Arc::clone(&mcp_conn),
                                Arc::clone(&auth_conn),
                                read_timeout,
                            )
                        });
                        let conn = http1::Builder::new()
                            .timer(TokioTimer::new())
                            .header_read_timeout(read_timeout)
                            .serve_connection(io, svc);
                        let _ = tokio::time::timeout(conn_timeout, conn).await;
                    });
                }
            }
        }
    });

    Ok(LoopbackMcpHandle {
        bind_addr,
        mcp_url,
        shutdown_tx: Some(shutdown_tx),
        join_handle,
    })
}

async fn handle_http_request(
    req: Request<hyper::body::Incoming>,
    mcp: Arc<ControlledMcpServer>,
    expected_auth: Arc<String>,
    read_timeout: Duration,
) -> std::result::Result<Response<Full<Bytes>>, hyper::Error> {
    let path = req.uri().path();
    let method = req.method().clone();
    if method == Method::GET && path == "/healthz" {
        let body = json!({
            "ok": true,
            "dataset_id": mcp.dataset().manifest.dataset_id,
            "dataset_manifest_sha256": mcp.dataset().dataset_manifest_sha256,
            "mandate": mcp.mandate().canonical_slug(),
            "as_of_session": mcp.as_of_session().to_string(),
        });
        return Ok(json_response(StatusCode::OK, &body));
    }

    if method != Method::POST || path != "/api/v1/platform/mcp" {
        return Ok(json_response(
            StatusCode::NOT_FOUND,
            &json!({"error": "not found"}),
        ));
    }

    let mut auth_headers = req.headers().get_all(hyper::header::AUTHORIZATION).iter();
    let auth_header = match (auth_headers.next(), auth_headers.next()) {
        (Some(v), None) => v.to_str().unwrap_or(""),
        _ => "",
    };
    let auth_ok = auth_header.len() == expected_auth.len()
        && bool::from(auth_header.as_bytes().ct_eq(expected_auth.as_bytes()));
    if !auth_ok {
        return Ok(json_response(
            StatusCode::UNAUTHORIZED,
            &json!({"error": "unauthorized"}),
        ));
    }

    let collected = match tokio::time::timeout(
        read_timeout,
        Limited::new(req.into_body(), MAX_MCP_LINE_BYTES).collect(),
    )
    .await
    {
        Ok(Ok(c)) => c.to_bytes(),
        Ok(Err(err)) => {
            if err.is::<http_body_util::LengthLimitError>() {
                return Ok(json_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &json!({"error": "MCP request body exceeded 1 MiB limit"}),
                ));
            }
            return Ok(json_response(
                StatusCode::BAD_REQUEST,
                &json!({"error": "failed reading MCP request body"}),
            ));
        }
        Err(_) => {
            return Ok(json_response(
                StatusCode::REQUEST_TIMEOUT,
                &json!({"error": "MCP request body read timed out"}),
            ));
        }
    };

    let parsed: Value = match serde_json::from_slice(&collected) {
        Ok(v) => v,
        Err(_) => {
            return Ok(json_response(
                StatusCode::OK,
                &jsonrpc_error(Value::Null, -32700, "Parse error: invalid JSON"),
            ));
        }
    };

    match mcp.handle_jsonrpc(parsed) {
        Some(resp) => Ok(json_response(StatusCode::OK, &resp)),
        None => Ok(Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Full::new(Bytes::new()))
            .unwrap()),
    }
}

fn json_response(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    let bytes = canonical_json_bytes(body);
    Response::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, "application/json")
        .header("x-content-type-options", "nosniff")
        .body(Full::new(Bytes::from(bytes)))
        .unwrap()
}
