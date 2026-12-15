//! Zero-mock loopback HTTP regression tests for `TradeGatewayBroker::get_order_status`
//! falling back to `GET /v1/orders?status=all&limit=500` and resolving nested bracket/OCO/OTO legs.

use prost::Message;
use quant_agent::broker::gateway::{pb, TradeGatewayBroker};
use quant_agent::broker::{Broker, BrokerError};
use quant_agent::config::ExecutionEnv;
use quant_agent::decimal::FixedDecimal;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn pb_dec(units: i64, nanos: i32) -> Option<pb::DecimalValue> {
    Some(pb::DecimalValue { units, nanos })
}

struct LoopbackGatewayServer {
    addr: SocketAddr,
    recorded_paths: Arc<Mutex<Vec<String>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl LoopbackGatewayServer {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(&str, &str) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded_paths = Arc::new(Mutex::new(Vec::new()));
        let recorded_bg = recorded_paths.clone();
        let handler = Arc::new(handler);

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let recorded_conn = recorded_bg.clone();
                let handler_conn = handler.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(2048);
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]);
                    let Some(first_line) = head.lines().next() else {
                        return;
                    };
                    let mut parts = first_line.split_whitespace();
                    let Some(method) = parts.next() else {
                        return;
                    };
                    let Some(raw_target) = parts.next() else {
                        return;
                    };
                    recorded_conn.lock().unwrap().push(raw_target.to_string());
                    let (status, content_type, body) = handler_conn(method, raw_target);
                    let reason = match status {
                        200 => "OK",
                        404 => "Not Found",
                        405 => "Method Not Allowed",
                        429 => "Too Many Requests",
                        503 => "Service Unavailable",
                        _ => "Error",
                    };
                    let retry_hdr = if matches!(status, 429 | 503) {
                        "Retry-After: 0\r\n"
                    } else {
                        ""
                    };
                    let resp_head = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\n{retry_hdr}Content-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp_head.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        Self {
            addr,
            recorded_paths,
            _task: task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn paths(&self) -> Vec<String> {
        self.recorded_paths.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn get_order_status_fallback_finds_nested_bracket_legs_protobuf() {
    let gw = LoopbackGatewayServer::start(|method, target| match (method, target) {
        ("GET", "/v1/orders/822af445-0000-4000-8000-000000000002") => (
            404,
            "application/json",
            br#"{"detail":"not found"}"#.to_vec(),
        ),
        ("GET", "/v1/orders/3d3d9ed3-0000-4000-8000-000000000003") => {
            (405, "application/x-protobuf", Vec::new())
        }
        ("GET", "/v1/orders/cid-deep-oco-1") => (
            404,
            "application/json",
            br#"{"detail":"not found"}"#.to_vec(),
        ),
        ("GET", "/v1/orders/missing-leg-id") => (
            404,
            "application/json",
            br#"{"detail":"not found"}"#.to_vec(),
        ),
        ("GET", "/v1/orders?status=all&limit=500") => {
            let deep_leg = pb::Order {
                id: "f1f3c090-0000-4000-8000-000000000004".to_string(),
                client_order_id: "cid-deep-oco-1".to_string(),
                symbol: "SQQQ".to_string(),
                status: pb::OrderStatus::Canceled as i32,
                raw_status: "canceled".to_string(),
                qty: pb_dec(10, 0),
                filled_qty: pb_dec(0, 0),
                ..Default::default()
            };
            let canceled_stop_leg = pb::Order {
                id: "822af445-0000-4000-8000-000000000002".to_string(),
                client_order_id: "cid-stop-leg".to_string(),
                symbol: "SQQQ".to_string(),
                status: pb::OrderStatus::Canceled as i32,
                raw_status: "canceled".to_string(),
                qty: pb_dec(10, 0),
                filled_qty: pb_dec(0, 0),
                legs: vec![deep_leg],
                ..Default::default()
            };
            let filled_tp_leg = pb::Order {
                id: "3d3d9ed3-0000-4000-8000-000000000003".to_string(),
                client_order_id: "cid-tp-leg".to_string(),
                symbol: "SQQQ".to_string(),
                status: pb::OrderStatus::Filled as i32,
                raw_status: "filled".to_string(),
                qty: pb_dec(7, 0),
                filled_qty: pb_dec(7, 0),
                filled_avg_price: pb_dec(31, 250_000_000),
                ..Default::default()
            };
            let parent = pb::Order {
                id: "d83a7d48-0000-4000-8000-000000000001".to_string(),
                client_order_id: "cid-parent".to_string(),
                symbol: "SQQQ".to_string(),
                status: pb::OrderStatus::Filled as i32,
                raw_status: "filled".to_string(),
                qty: pb_dec(10, 0),
                filled_qty: pb_dec(10, 0),
                legs: vec![canceled_stop_leg, filled_tp_leg],
                ..Default::default()
            };
            let empty_cid_order = pb::Order {
                id: "unrelated-no-cid".to_string(),
                client_order_id: String::new(),
                symbol: "AAPL".to_string(),
                status: pb::OrderStatus::New as i32,
                raw_status: "new".to_string(),
                qty: pb_dec(1, 0),
                filled_qty: pb_dec(0, 0),
                ..Default::default()
            };
            let resp = pb::ListOrdersResponse {
                orders: vec![empty_cid_order, parent],
            };
            (200, "application/x-protobuf", resp.encode_to_vec())
        }
        other => panic!("unexpected request: {other:?}"),
    })
    .await;

    let broker = TradeGatewayBroker::new(
        gw.base_url(),
        Some("example-gateway-token-canary-01".to_string()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();

    // 1. Nested canceled stop leg resolves after 404 on single-order endpoint.
    let canceled = broker
        .get_order_status("822af445-0000-4000-8000-000000000002")
        .await
        .unwrap();
    assert_eq!(
        canceled.broker_order_ref,
        "822af445-0000-4000-8000-000000000002"
    );
    assert_eq!(canceled.status, "canceled");
    assert_eq!(canceled.filled_quantity, fd("0"));
    assert!(canceled.is_terminal());

    // 2. Nested filled leg resolves after 405 and preserves exact filled_quantity / price.
    let filled = broker
        .get_order_status("3d3d9ed3-0000-4000-8000-000000000003")
        .await
        .unwrap();
    assert_eq!(filled.status, "filled");
    assert_eq!(filled.filled_quantity, fd("7"));
    assert_eq!(filled.filled_avg_price, Some(fd("31.25")));

    // 3. Deeply nested leg matches by client_order_id.
    let deep = broker.get_order_status("cid-deep-oco-1").await.unwrap();
    assert_eq!(
        deep.broker_order_ref,
        "f1f3c090-0000-4000-8000-000000000004"
    );
    assert_eq!(deep.status, "canceled");

    // 4. Truly missing order still returns 404 fail-closed.
    let err = broker.get_order_status("missing-leg-id").await.unwrap_err();
    assert!(
        matches!(err, BrokerError::HttpStatus { status: 404, .. }),
        "expected 404 HttpStatus, got {err:?}"
    );

    // 5. Empty/whitespace ref fails closed without matching an empty client_order_id or hitting HTTP.
    let count_before_empty = gw.paths().len();
    let empty_err = broker.get_order_status("   ").await.unwrap_err();
    assert!(
        matches!(empty_err, BrokerError::HttpStatus { status: 404, .. }),
        "expected 404 HttpStatus for empty ref, got {empty_err:?}"
    );
    assert_eq!(gw.paths().len(), count_before_empty);

    assert_eq!(
        gw.paths()
            .iter()
            .filter(|p| p.as_str() == "/v1/orders?status=all&limit=500")
            .count(),
        4
    );
}

#[tokio::test]
async fn get_order_status_fallback_finds_nested_bracket_legs_json() {
    let gw = LoopbackGatewayServer::start(|method, target| match (method, target) {
        ("GET", "/v1/orders/json-stop-leg") | ("GET", "/v1/orders/json-filled-leg") => (
            404,
            "application/json",
            br#"{"detail":"not found"}"#.to_vec(),
        ),
        ("GET", "/v1/orders?status=all&limit=500") => {
            let payload = json!({
                "orders": [{
                    "id": "json-parent-1",
                    "client_order_id": "cid-json-parent",
                    "symbol": "CSCO",
                    "side": "buy",
                    "order_type": "market",
                    "order_class": "bracket",
                    "time_in_force": "day",
                    "qty": "4",
                    "filled_qty": "4",
                    "status": "filled",
                    "raw_status": "filled",
                    "legs": [
                        {
                            "id": "json-stop-leg",
                            "client_order_id": "cid-json-stop",
                            "symbol": "CSCO",
                            "side": "sell",
                            "order_type": "stop",
                            "qty": "4",
                            "filled_qty": "0",
                            "status": "canceled",
                            "raw_status": "canceled"
                        },
                        {
                            "id": "json-filled-leg",
                            "client_order_id": "cid-json-filled",
                            "symbol": "CSCO",
                            "side": "sell",
                            "order_type": "limit",
                            "qty": "4",
                            "filled_qty": "4",
                            "filled_avg_price": "62.50",
                            "status": "filled",
                            "raw_status": "filled"
                        }
                    ]
                }]
            });
            (200, "application/json", payload.to_string().into_bytes())
        }
        other => panic!("unexpected request: {other:?}"),
    })
    .await;

    let broker = TradeGatewayBroker::new(
        gw.base_url(),
        Some("example-gateway-token-canary-02".to_string()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();

    let canceled = broker.get_order_status("json-stop-leg").await.unwrap();
    assert_eq!(canceled.status, "canceled");
    assert_eq!(canceled.filled_quantity, fd("0"));
    assert!(canceled.is_terminal());

    let filled = broker.get_order_status("json-filled-leg").await.unwrap();
    assert_eq!(filled.status, "filled");
    assert_eq!(filled.filled_quantity, fd("4"));
    assert_eq!(filled.filled_avg_price, Some(fd("62.50")));
}

#[tokio::test]
async fn get_order_status_does_not_fallback_on_429_or_503() {
    let gw = LoopbackGatewayServer::start(|method, target| match (method, target) {
        ("GET", "/v1/orders/rate-limited-leg") => (
            429,
            "application/json",
            br#"{"detail":"rate limited"}"#.to_vec(),
        ),
        ("GET", "/v1/orders/unavailable-leg") => (
            503,
            "application/json",
            br#"{"detail":"upstream unavailable"}"#.to_vec(),
        ),
        other => panic!("unexpected fallback or request on transient error: {other:?}"),
    })
    .await;

    let broker = TradeGatewayBroker::new(
        gw.base_url(),
        Some("example-gateway-token-canary-03".to_string()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();

    let err_429 = broker
        .get_order_status("rate-limited-leg")
        .await
        .unwrap_err();
    assert!(
        matches!(err_429, BrokerError::HttpStatus { status: 429, .. }),
        "expected 429 HttpStatus, got {err_429:?}"
    );

    let err_503 = broker
        .get_order_status("unavailable-leg")
        .await
        .unwrap_err();
    assert!(
        matches!(err_503, BrokerError::HttpStatus { status: 503, .. }),
        "expected 503 HttpStatus, got {err_503:?}"
    );

    assert!(
        gw.paths().iter().all(|p| !p.starts_with("/v1/orders?")),
        "429/503 must fail closed without falling back to list orders: {:?}",
        gw.paths()
    );
}
