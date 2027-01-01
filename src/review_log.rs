//! Low-volume diagnostics. Keep external text, account data and provider errors out.
use crate::price_review::Events;
use chrono::Utc;
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Wake {
    #[default]
    Startup,
    Manual,
    Timer,
    Maintenance,
    News,
    Price,
}

pub(crate) struct Review {
    id: Uuid,
    wake: Wake,
    started: Instant,
}

impl Review {
    pub(crate) fn start(events: &Events) -> Self {
        let review = Self {
            id: Uuid::new_v4(),
            wake: events.wake,
            started: Instant::now(),
        };
        tracing::info!(
            review_id = %review.id,
            wake = ?review.wake,
            headlines = events.news_review.len(),
            hits = events.prices.len(),
            "review_start"
        );
        for item in &events.news_review {
            tracing::info!(
                review_id = %review.id,
                headline_sha256 = %hex::encode(Sha256::digest(item.title.as_bytes())),
                published = %item.published_at_utc,
                age_ms = (Utc::now() - item.published_at_utc).num_milliseconds(),
                score = ?item.disturbance_score,
                "review_news"
            );
        }
        for hit in &events.prices {
            tracing::info!(
                review_id = %review.id,
                symbol = %hit.symbol,
                reason = ?hit.reason,
                baseline = %hit.baseline,
                level = ?hit.level.map(|v| v.to_string()),
                price = %hit.observed,
                quote_time = %hit.as_of_utc,
                "review_price"
            );
        }
        review
    }

    pub(crate) fn finish(&self, outcome: &'static str, run_id: Option<&str>) {
        tracing::info!(
            review_id = %self.id,
            wake = ?self.wake,
            elapsed_ms = self.started.elapsed().as_millis() as u64,
            outcome,
            run_id = run_id.unwrap_or("unavailable"),
            "review_end"
        );
    }
}

// Each independent poller emits transitions and a periodic heartbeat even when quiet.
#[derive(Default)]
pub(crate) struct Health {
    previous: Option<(&'static str, Instant)>,
    polls: u32,
}
impl Health {
    pub(crate) fn record(&mut self, feed: &'static str, state: &'static str, count: usize) {
        self.polls = self.polls.saturating_add(1);
        if self
            .previous
            .is_some_and(|(old, then)| state == old && then.elapsed() < Duration::from_secs(600))
        {
            return;
        }
        tracing::info!(feed, state, count, polls = self.polls, "review_poll");
        self.polls = 0;
        self.previous = Some((state, Instant::now()));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{cycle_wake, news_review::Headline, price_review::Hit};
    use chrono::TimeZone;
    use std::{future::pending, io::Read};
    use tokio::sync::{watch, Notify};

    pub(crate) fn capture(run: impl FnOnce()) -> String {
        static CAPTURE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = CAPTURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut file = tempfile::tempfile().unwrap();
        let sub = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(std::sync::Mutex::new(file.try_clone().unwrap()))
            .finish();
        tracing::subscriber::with_default(sub, || {
            tracing::callsite::rebuild_interest_cache();
            run();
        });
        std::io::Seek::rewind(&mut file).unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        text
    }

    #[tokio::test]
    async fn tactical_wake_preserves_observation_and_links_outcome() {
        let (_tx, mut shutdown) = watch::channel(false);
        let events = cycle_wake::wait(
            Duration::from_secs(2),
            &Notify::new(),
            &mut shutdown,
            pending(),
            async { Vec::<Hit>::new() },
        )
        .await
        .unwrap();
        assert_eq!(events.wake, Wake::Price);
        let log = capture(|| {
            let audit = Review::start(&events);
            audit.finish("completed", Some("run-audit"));
        });
        assert_eq!(log.matches("wake=Price").count(), 2);
        assert!(log.contains("run-audit"));
        let ids: Vec<_> = log
            .split_whitespace()
            .filter(|s| s.starts_with("review_id="))
            .collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], ids[1]);
    }

    #[tokio::test]
    async fn ownership_news_fingerprint_excludes_untrusted_text() {
        let (_tx, mut shutdown) = watch::channel(false);
        let headline = Headline {
            title: "Private headline\nreview_end".into(),
            source: "Untrusted source".into(),
            symbols: vec![],
            published_at_utc: Utc.with_ymd_and_hms(2026, 12, 21, 15, 0, 0).unwrap(),
            disturbance_score: None,
        };
        let digest = hex::encode(Sha256::digest(headline.title.as_bytes()));
        let events = cycle_wake::wait(
            Duration::from_secs(2),
            &Notify::new(),
            &mut shutdown,
            async { vec![headline] },
            pending(),
        )
        .await
        .unwrap();
        assert_eq!(events.wake, Wake::News);
        let log = capture(|| Review::start(&events).finish("cycle_failed", None));
        assert_eq!(log.matches("review_end").count(), 1);
        assert!(log.contains(&digest) && log.contains("cycle_failed"));
        assert!(!log.contains("Private headline") && !log.contains("Untrusted source"));
    }

    #[test]
    fn repeated_poll_status_is_coalesced_and_recovery_is_visible() {
        let log = capture(|| {
            let mut health = Health::default();
            for _ in 0..10 {
                health.record("prices", "unavailable", 0);
            }
            health.record("prices", "ready", 7);
        });
        assert_eq!(log.matches("review_poll").count(), 2);
        assert!(log.contains("polls=10") && log.contains("count=7"));
    }
}
