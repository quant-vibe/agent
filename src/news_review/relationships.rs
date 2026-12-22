//! Use the time between news reads for optional graph enrichment. No detached tasks.
use super::{QuantVibeClient, Scope};
use crate::{quantvibe_client::QuantVibeClientError, review_log::Health};
use serde_json::Value;
use std::{future::Future, pin::Pin};
use tokio::time::{sleep_until, timeout_at, Instant};

type Read<'a> = Pin<Box<dyn Future<Output = Result<Value, QuantVibeClientError>> + Send + 'a>>;

pub(super) struct Lookup<'a> {
    client: &'a QuantVibeClient,
    batches: std::vec::IntoIter<Vec<String>>,
    pending: Option<Read<'a>>,
    health: Health,
}

impl<'a> Lookup<'a> {
    pub(super) fn new(scope: &Scope, client: &'a QuantVibeClient) -> Self {
        let mut roots: Vec<_> = scope
            .symbols
            .iter()
            .filter(|_| scope.material_only)
            .filter_map(|s| crate::engine::is_candidate_ticker(s))
            .collect();
        roots.sort();
        roots.dedup();
        let batches = roots
            .chunks(25)
            .map(<[String]>::to_vec)
            .collect::<Vec<_>>()
            .into_iter();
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
