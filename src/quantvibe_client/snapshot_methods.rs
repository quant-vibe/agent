use super::{
    canonicalize_symbol, encode_segment, to_dash_alias, DeserializeOwned, Duration,
    GroundTruthPackProto, HeaderMap, Method, QuantVibeClient, QuantVibeClientError,
};
use reqwest::header::{ALLOW, RETRY_AFTER};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(2);

/// Shared by the initial inputs, benchmark fallback, decision hydration, adaptation
/// and post-validation telemetry. Never cache this state on a long-lived client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DecisionSnapshots {
    Immediate,
    Deferred,
    ReadOnly,
}

impl DecisionSnapshots {
    // A router can declare methods without an OPTIONS handler. Neither CORS
    // policy nor a generic success body establishes method support.
    fn advertised(status: u16, headers: &HeaderMap) -> Self {
        if matches!(status, 429 | 503) || headers.contains_key(RETRY_AFTER) {
            return Self::ReadOnly;
        }
        if headers
            .get_all(ALLOW)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|method| method.trim() == "POST")
        {
            Self::Immediate
        } else {
            Self::Deferred
        }
    }

    pub(crate) fn can_persist(&self) -> bool {
        *self != Self::ReadOnly
    }

    /// A missing symbol is local to its request. An unavailable write path
    /// disables both immediate and deferred writes for the rest of this cycle.
    pub(crate) fn stop_on_failure(&mut self, err: &QuantVibeClientError) -> bool {
        if matches!(
            err,
            QuantVibeClientError::HttpStatus {
                status: 403 | 405 | 429 | 501 | 503,
                ..
            }
        ) {
            *self = Self::ReadOnly;
            return true;
        }
        false
    }

    pub(crate) async fn fetch(
        &mut self,
        client: &QuantVibeClient,
        symbol: &str,
    ) -> Result<GroundTruthPackProto, QuantVibeClientError> {
        if *self != Self::Immediate || !client.has_api_key() {
            return client.get_ground_truth(symbol).await;
        }
        let canon = canonicalize_symbol(symbol);
        if canon.is_empty() {
            return client.get_ground_truth(symbol).await;
        }
        match client
            .post_ground_truth::<GroundTruthPackProto>(&canon)
            .await
        {
            Ok(mut pack) => {
                if !pack.symbol.trim().is_empty() {
                    pack.symbol = canonicalize_symbol(&pack.symbol);
                }
                Ok(pack)
            }
            Err(QuantVibeClientError::HttpStatus { status: 404, .. }) => {
                client.get_ground_truth(symbol).await
            }
            Err(err) if self.stop_on_failure(&err) => client.get_ground_truth(symbol).await,
            Err(err) => Err(err),
        }
    }
}

impl QuantVibeClient {
    /// Discover the route once per active cycle without sending a bearer token,
    /// positions or any model-generated data.
    pub(crate) async fn decision_snapshots(
        &self,
        benchmark: &str,
        enabled: bool,
    ) -> DecisionSnapshots {
        if !enabled || !self.has_api_key() || self.assert_allowed_upload_target().is_err() {
            return DecisionSnapshots::ReadOnly;
        }
        let symbol = canonicalize_symbol(benchmark);
        if symbol.is_empty() {
            return DecisionSnapshots::Deferred;
        }
        let url = format!(
            "{}/api/v1/platform/ground-truth/{}",
            self.api_base_url,
            encode_segment(&symbol)
        );
        match self
            .http
            .request(Method::OPTIONS, url)
            .timeout(DISCOVERY_TIMEOUT)
            .send()
            .await
        {
            Ok(response) => {
                DecisionSnapshots::advertised(response.status().as_u16(), response.headers())
            }
            Err(_) => DecisionSnapshots::Deferred,
        }
    }

    /// Only retry a missing dotted symbol, once, using the dash alias.
    pub(super) async fn post_ground_truth<T: DeserializeOwned>(
        &self,
        canon: &str,
    ) -> Result<T, QuantVibeClientError> {
        let path = format!("/api/v1/platform/ground-truth/{}", encode_segment(canon));
        let body = serde_json::json!({});
        match self.post_json(&path, &body, None, false).await {
            Err(err @ QuantVibeClientError::HttpStatus { status: 404, .. }) => {
                let Some(dash) = to_dash_alias(canon).filter(|dash| dash != canon) else {
                    return Err(err);
                };
                let alt = format!("/api/v1/platform/ground-truth/{}", encode_segment(&dash));
                self.post_json(&alt, &body, None, false).await
            }
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::DecisionSnapshots::*;
    use super::*;
    use reqwest::header::{HeaderValue, ACCESS_CONTROL_ALLOW_METHODS};

    #[test]
    fn advertised_write_requires_exact_method_and_honors_backoff() {
        let mut headers = HeaderMap::new();
        assert_eq!(DecisionSnapshots::advertised(200, &headers), Deferred);
        headers.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("POST"),
        );
        headers.insert(ALLOW, HeaderValue::from_static("GET,HEAD,XPOST,POSTER"));
        assert_eq!(DecisionSnapshots::advertised(200, &headers), Deferred);
        headers.append(ALLOW, HeaderValue::from_static("OPTIONS, POST"));
        assert_eq!(DecisionSnapshots::advertised(200, &headers), Immediate);
        headers.insert(RETRY_AFTER, HeaderValue::from_static("30"));
        assert_eq!(DecisionSnapshots::advertised(200, &headers), ReadOnly);
        assert!(!DecisionSnapshots::advertised(200, &headers).can_persist());
    }

    #[test]
    fn snapshot_route_support_is_independent_of_method_order() {
        for methods in ["GET,HEAD,POST", "POST, GET", "HEAD, POST ,GET"] {
            let mut headers = HeaderMap::new();
            headers.insert(ALLOW, HeaderValue::from_static(methods));
            assert_eq!(DecisionSnapshots::advertised(405, &headers), Immediate);
        }
    }

    #[test]
    fn overload_prevents_writes_even_with_advertised_post_and_no_retry_header() {
        let mut headers = HeaderMap::new();
        headers.insert(ALLOW, HeaderValue::from_static("GET,HEAD,POST"));
        for status in [429, 503] {
            assert_eq!(DecisionSnapshots::advertised(status, &headers), ReadOnly);
            assert_eq!(
                DecisionSnapshots::advertised(status, &HeaderMap::new()),
                ReadOnly
            );
        }
    }

    fn write_failure(status: u16) -> QuantVibeClientError {
        QuantVibeClientError::HttpStatus {
            status,
            path: "/api/v1/platform/ground-truth/SPY".into(),
            body: String::new(),
        }
    }

    #[test]
    fn unsupported_write_stops_all_phases_until_the_next_cycle() {
        for methods in ["GET,HEAD,POST", "POST, GET", "HEAD, POST ,GET"] {
            let mut headers = HeaderMap::new();
            headers.insert(ALLOW, HeaderValue::from_static(methods));
            for status in [403, 405, 429, 501, 503] {
                let mut cycle = DecisionSnapshots::advertised(200, &headers);
                assert_eq!(cycle, Immediate);
                assert!(cycle.stop_on_failure(&write_failure(status)));
                assert_eq!(cycle, ReadOnly);
                assert!(!cycle.can_persist());
                assert_eq!(DecisionSnapshots::advertised(200, &headers), Immediate);
                let mut deferred = Deferred;
                assert!(deferred.can_persist());
                assert!(deferred.stop_on_failure(&write_failure(status)));
                assert!(!deferred.can_persist());
            }
        }
    }

    #[test]
    fn symbol_missing_does_not_disable_persistence_for_other_symbols() {
        let mut cycle = Immediate;
        assert!(!cycle.stop_on_failure(&write_failure(404)));
        assert_eq!(cycle, Immediate);
        assert!(cycle.can_persist());
    }

    #[tokio::test]
    async fn disabled_or_anonymous_cycle_never_connects_to_discover_methods() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        for (key, enabled) in [(Some("qv_test_disabled".into()), false), (None, true)] {
            let client = QuantVibeClient::new(&endpoint, key).unwrap();
            assert_eq!(client.decision_snapshots("SPY", enabled).await, ReadOnly);
        }
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn discovery_timeout_defers_writes_without_blocking_the_cycle() {
        // The OS accepts connections on the listening socket. No application
        // services the socket, so this exercises the real request deadline.
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let client = QuantVibeClient::new(endpoint, Some("qv_test_timeout".into())).unwrap();
        let started = std::time::Instant::now();
        let cycle = tokio::time::timeout(
            DISCOVERY_TIMEOUT + Duration::from_secs(3),
            client.decision_snapshots("SPY", true),
        )
        .await
        .expect("discovery must have a shorter deadline than the regular request timeout");
        assert_eq!(cycle, Deferred);
        assert!(started.elapsed() >= DISCOVERY_TIMEOUT);
        listener.set_nonblocking(true).unwrap();
        assert!(listener.accept().is_ok());
    }

    /// Run against an isolated Terminal with SPY history, a scoped writable
    /// agent key and a read-only agent key. Both keys need data:read.
    #[cfg(feature = "live-harness-e2e")]
    #[tokio::test]
    async fn local_terminal_pins_exact_snapshot_then_falls_back_for_read_only_key() {
        let port: u16 = std::env::var("QUANT_E2E_TERMINAL_PORT")
            .expect("isolated loopback Terminal port")
            .parse()
            .unwrap();
        let base = format!("http://127.0.0.1:{port}");
        let writable = QuantVibeClient::new(
            &base,
            Some(std::env::var("QUANT_E2E_AGENT_KEY").expect("local writable key")),
        )
        .unwrap();
        let reader = QuantVibeClient::new(
            &base,
            Some(std::env::var("QUANT_E2E_READ_KEY").expect("local read-only key")),
        )
        .unwrap();
        let mut cycle = writable.decision_snapshots("SPY", true).await;
        assert_eq!(cycle, Immediate);
        let pin = cycle.fetch(&writable, "SPY").await.unwrap();
        assert_eq!(cycle, Immediate);
        assert_eq!(pin.symbol, "SPY");
        assert!(pin.snapshot_id.starts_with("gt_"));
        assert_eq!(
            writable.get_ground_truth("SPY").await.unwrap().snapshot_id,
            pin.snapshot_id
        );
        let mut restricted = reader.decision_snapshots("SPY", true).await;
        assert_eq!(restricted, Immediate);
        assert_eq!(
            restricted.fetch(&reader, "SPY").await.unwrap().snapshot_id,
            pin.snapshot_id
        );
        assert_eq!(restricted, ReadOnly);
        assert!(!restricted.can_persist());
        // Even a write-capable client must only read after the first refusal.
        assert_eq!(
            restricted.fetch(&writable, "MSFT").await.unwrap().symbol,
            "MSFT"
        );
        assert!(!restricted.can_persist());
        println!("persisted snapshot {}", pin.snapshot_id);
    }
}
