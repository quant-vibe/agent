//! Use the time between news reads for optional graph enrichment. No detached tasks.
use super::{QuantVibeClient, Scope};
use crate::{quantvibe_client::QuantVibeClientError, review_log::Health};
use serde_json::Value;
use std::{future::Future, pin::Pin};
use tokio::time::{sleep_until, timeout_at, Instant};

type Read<'a> = Pin<Box<dyn Future<Output = Result<Value, QuantVibeClientError>> + Send + 'a>>;

// The service resolves symbols sequentially. Keep each request small enough
// to finish within the transport timeout even on a busy feed.
fn batches(scope: &Scope) -> std::vec::IntoIter<Vec<String>> {
    let mut roots: Vec<_> = scope
        .symbols
        .iter()
        .filter(|_| scope.material_only)
        .filter_map(|s| crate::engine::is_candidate_ticker(s))
        .collect();
    roots.sort();
    roots.dedup();
    roots
        .chunks(5)
        .map(<[String]>::to_vec)
        .collect::<Vec<_>>()
        .into_iter()
}

pub(super) struct Lookup<'a> {
    client: &'a QuantVibeClient,
    batches: std::vec::IntoIter<Vec<String>>,
    pending: Option<Read<'a>>,
    health: Health,
}

impl<'a> Lookup<'a> {
    pub(super) fn new(scope: &Scope, client: &'a QuantVibeClient) -> Self {
        let batches = batches(scope);
        Self {
            client,
            batches,
            pending: None,
            health: Health::default(),
        }
    }

    pub(super) async fn during_interval(
        &mut self,
        scope: &mut Scope,
        permitted: impl Fn() -> bool,
    ) {
        let deadline = Instant::now() + scope.interval;
        while Instant::now() < deadline {
            if self.pending.is_none() {
                let Some(batch) = self.batches.next() else {
                    break;
                };
                if !scope.active(chrono::Utc::now()) || !permitted() {
                    break;
                }
                let client = self.client;
                self.pending = Some(Box::pin(async move {
                    client.review_relationships(&batch).await
                }));
            }
            // Borrow the read. An elapsed poll interval leaves the HTTP request alive
            // for the next interval, still bounded by the client's transport timeout.
            let Some(result) = read_until(deadline, &mut self.pending).await else {
                break;
            };
            if !apply(scope, result, &mut self.health) {
                self.batches = Vec::new().into_iter();
                break;
            }
        }
        sleep_until(deadline).await;
    }
}

async fn read_until<F: Future + Unpin>(
    deadline: Instant,
    read: &mut Option<F>,
) -> Option<F::Output> {
    let result = timeout_at(deadline, read.as_mut()?).await.ok()?;
    *read = None;
    Some(result)
}

fn apply(
    scope: &mut Scope,
    response: Result<Value, QuantVibeClientError>,
    health: &mut Health,
) -> bool {
    let state = match response {
        Ok(doc) if scope.include_relationships(&doc) => "loaded",
        Ok(_) => "unavailable",
        Err(QuantVibeClientError::Transport(e)) if e.is_timeout() => "timeout",
        Err(QuantVibeClientError::SubscriptionRequired(_)) => "subscription_required",
        Err(_) => "read_failed",
    };
    health.record("relationships", state, scope.related.len());
    state == "loaded"
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    fn instruments(n: usize) -> Scope {
        let funds = [
            "SPY", "QQQ", "IWM", "DIA", "VTI", "VOO", "GLD", "SLV", "TLT", "XLK", "XLE", "XLF",
            "XLV", "XLP", "XLY", "XLC", "XLI", "XLU", "XLRE", "XLB", "EEM", "EFA", "BND", "HYG",
            "LQD", "SHY",
        ];
        let mut scope = super::super::tests::scope();
        scope.material_only = true;
        scope.symbols = funds.into_iter().take(n).map(String::from).collect();
        scope
    }
    #[test]
    fn tactical_relationship_reads_fit_small_sequential_batches() {
        for n in 0..=26 {
            let scope = instruments(n);
            let calls = batches(&scope).collect::<Vec<_>>();
            assert_eq!(calls.len(), n.div_ceil(5));
            assert!(calls.iter().all(|v| (1..=5).contains(&v.len())));
            assert_eq!(calls.iter().map(Vec::len).sum::<usize>(), n);
        }
    }
    #[test]
    fn ownership_batches_preserve_coverage_without_querying_disabled_scopes() {
        let mut scope = instruments(26);
        let mut expected: Vec<_> = scope.symbols.iter().cloned().collect();
        expected.sort();
        let calls = batches(&scope).collect::<Vec<_>>();
        assert_eq!(calls.last().unwrap().len(), 1);
        assert_eq!(calls.len(), 6);
        assert_eq!(calls.into_iter().flatten().collect::<Vec<_>>(), expected);
        scope.material_only = false;
        assert_eq!(batches(&scope).len(), 0);
    }

    #[cfg(feature = "live-harness-e2e")]
    #[test]
    fn live_relationship_batches_complete_between_news_polls() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let log = crate::review_log::tests::capture(|| {
            rt.block_on(async {
                let (_, client) = crate::adapters::live_review_tests::config();
                let mut scope = instruments(11);
                scope.interval = Duration::from_secs(15);
                assert!(scope.active(chrono::Utc::now()));
                let mut lookup = Lookup::new(&scope, &client);
                assert_eq!(lookup.batches.len(), 3);
                for _ in 0..4 {
                    let start = Instant::now();
                    lookup.during_interval(&mut scope, || true).await;
                    assert!(start.elapsed() < scope.interval + Duration::from_secs(3));
                    let response = client.latest_news_feed().await.unwrap();
                    assert!(response["result"]["structuredContent"]["items"]
                        .as_array()
                        .is_some_and(|v| !v.is_empty()));
                    if lookup.pending.is_none() && lookup.batches.len() == 0 {
                        break;
                    }
                }
                assert!(lookup.pending.is_none() && lookup.batches.len() == 0);
            })
        });
        assert!(log.contains("feed=\"relationships\" state=\"loaded\""));
        assert!(!log
            .lines()
            .any(|l| l.contains("feed=\"relationships\"") && !l.contains("state=\"loaded\"")));
    }

    #[tokio::test]
    async fn tactical_news_deadline_preserves_a_slower_read() {
        let start = Instant::now();
        let mut read = Some(Box::pin(sleep_until(start + Duration::from_millis(3200))));
        assert!(read_until(start + Duration::from_millis(10), &mut read)
            .await
            .is_none());
        assert!(read.is_some());
        assert!(read_until(start + Duration::from_secs(8), &mut read)
            .await
            .is_some());
        assert!(start.elapsed() > Duration::from_secs(3));
        assert!(read.is_none());
    }

    #[test]
    fn ownership_unavailable_graph_keeps_direct_coverage_and_reports_recovery() {
        let mut scope = super::super::tests::scope();
        scope.material_only = true;
        let before = scope.symbols.clone();
        let mut health = Health::default();
        let log = crate::review_log::tests::capture(|| {
            let mut graph = super::super::tests::feed(vec![]);
            assert!(!apply(&mut scope, Ok(graph.clone()), &mut health));
            assert_eq!(before, scope.symbols);
            assert!(scope.related.is_empty());
            graph["result"]["structuredContent"] = serde_json::json!({"available":true,"exposures":[
                {"symbol":"NVDA","entity_edges":[{"hub_id":"ticker:SUP","relation_type":"key_supplier"}]}]});
            assert!(apply(&mut scope, Ok(graph), &mut health));
        });
        assert_eq!(scope.related.len(), 1);
        assert_eq!(scope.symbols, before);
        assert!(log.contains("unavailable") && log.contains("loaded") && log.contains("count=1"));
    }
}
