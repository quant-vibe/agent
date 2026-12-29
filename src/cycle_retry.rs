//! Per-daemon scheduling for fresh decision cycles after an unavailable model service.
//! No order, prompt, quote or account state survives in this timer.
use crate::{adapters::AdapterError, engine::EngineError};
use std::time::Duration;
use uuid::Uuid;

const STEPS_SECONDS: [u64; 4] = [300, 600, 1200, 1800];
const CAP_SECONDS: u64 = STEPS_SECONDS[STEPS_SECONDS.len() - 1];

#[derive(Default)]
pub struct ProviderRetry {
    failures: u32,
}

impl ProviderRetry {
    pub(crate) fn cycle_wait(
        &self,
        cfg: &crate::config::AgentConfig,
        now: chrono::DateTime<chrono::Utc>,
        errors: u32,
    ) -> Duration {
        let base = crate::cycle_guards::compute_session_aware_sleep_duration(cfg, now);
        let ordinary = crate::cli::cycle_sleep_with_error_backoff(base, errors);
        if self.failures == 0 {
            return ordinary;
        }
        // Preserve throttling for fast desks, including when the error floor
        // exceeds the configured interval. Still wake at the session boundary.
        let scheduled = if ordinary > base {
            crate::cycle_guards::compute_session_aware_sleep_duration_at(
                ordinary.as_secs(),
                0,
                0,
                cfg.effective_schedule_mode(),
                cfg.risk_overrides.allow_extended_hours.unwrap_or(true),
                now,
            )
        } else {
            base
        };
        self.delay_after_errors(scheduled, errors)
            .unwrap_or(ordinary)
    }
    /// Record a finished cycle. No decision or order is retained.
    pub fn record(&mut self, error: Option<&EngineError>) {
        self.failures = match error {
            Some(EngineError::Adapter(err)) if unavailable(err) => self.failures.saturating_add(1),
            _ => 0,
        };
    }

    /// Limit the wait by the desk's next scheduled cycle or session open.
    /// Return None to preserve ordinary handling for all other outcomes.
    pub fn delay(&self, scheduled: Duration) -> Option<Duration> {
        self.delay_after_errors(scheduled, self.failures)
    }

    fn delay_after_errors(&self, scheduled: Duration, errors: u32) -> Option<Duration> {
        if self.failures == 0 {
            return None;
        }
        let draw = Uuid::new_v4().as_u128() as u64;
        let proposed = retry_delay(self.failures, draw);
        let delay = bounded_wait(proposed, scheduled, errors);
        tracing::info!(
            consecutive_provider_failures = self.failures,
            jittered_seconds = proposed.as_secs(),
            retry_seconds = delay.as_secs(),
            "model service unavailable; scheduling a fresh decision cycle"
        );
        Some(delay)
    }
}

fn bounded_wait(proposed: Duration, scheduled: Duration, errors: u32) -> Duration {
    crate::cli::cycle_sleep_with_error_backoff(proposed, errors).min(scheduled)
}

fn retry_delay(failures: u32, sample: u64) -> Duration {
    let step = STEPS_SECONDS[(failures.saturating_sub(1) as usize).min(STEPS_SECONDS.len() - 1)];
    // Keep jitter even at saturation. Clipping a positive offset at the cap
    // would wake every long-running outage on the same boundary.
    let spread = step / 10;
    let low = step - spread;
    let high = (step + spread).min(CAP_SECONDS);
    Duration::from_secs(low + sample % (high - low + 1))
}

fn unavailable(error: &AdapterError) -> bool {
    match error {
        AdapterError::HttpStatus { status: 503, .. } => true,
        // A terminal remote task wraps the upstream HTTP status as text.
        // Only inspect its error header, never an arbitrary body or a task ID.
        AdapterError::Process(message) => {
            let Some((_, detail)) = message
                .strip_prefix("agent-swarm task `")
                .and_then(|s| s.split_once("` failed: "))
            else {
                return false;
            };
            let detail = detail.strip_prefix("HARNESS_ERROR: ").unwrap_or(detail);
            let detail = detail.strip_prefix("harness error: ").unwrap_or(detail);
            if let Some(rpc) = detail.strip_prefix("`session/prompt` failed (") {
                return rpc.split_once("): ").is_some_and(|(code, message)| {
                    code.parse::<i32>().is_ok() && service_unavailable(message, "HTTP ")
                });
            }
            let status = match detail.strip_prefix("Reconnecting... ") {
                Some(progress) => progress.split_once(" (").map_or("", |(_, status)| status),
                None => detail,
            };
            service_unavailable(status, "unexpected status ")
        }
        _ => false,
    }
}

fn service_unavailable(message: &str, prefix: &str) -> bool {
    message
        .strip_prefix(prefix)
        .and_then(|s| s.strip_prefix("503 Service Unavailable"))
        .is_some_and(|tail| tail.is_empty() || tail.starts_with([':', ',', ')']))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::cycle_wake::{wait_with_config_notify, WaitOutcome};
    use std::future::pending;
    use tokio::sync::{watch, Notify};

    fn http(status: u16) -> EngineError {
        AdapterError::HttpStatus {
            status,
            body: String::new(),
        }
        .into()
    }

    #[test]
    fn tactical_outage_spreads_retries_and_keeps_retrying_at_the_cap() {
        let mut retry = ProviderRetry::default();
        let err = http(503);
        let normal = Duration::from_secs(1800);
        for (index, (low, high)) in [
            (270, 330),
            (540, 660),
            (1080, 1320),
            (1620, 1800),
            (1620, 1800),
        ]
        .into_iter()
        .enumerate()
        {
            retry.record(Some(&err));
            let delay = retry.delay(normal).unwrap();
            assert!((low..=high).contains(&delay.as_secs()));
            if index < 3 {
                assert!(delay < normal);
            }
            assert_eq!(retry_delay(index as u32 + 1, 0).as_secs(), low);
            assert_eq!(retry_delay(index as u32 + 1, high - low).as_secs(), high);
        }
        retry.failures = u32::MAX;
        retry.record(Some(&err));
        assert!(retry.delay(normal).unwrap() <= normal);
        assert_eq!(retry.failures, u32::MAX);
        retry.record(None);
        assert_eq!(retry.delay(normal), None);
        retry.record(Some(&err));
        assert!(retry.delay(normal).unwrap().as_secs() <= 330);
    }

    #[test]
    fn ownership_wrapped_outage_resets_to_hourly_without_replaying_other_errors() {
        let mut retry = ProviderRetry::default();
        let hourly = Duration::from_secs(3600);
        for detail in [
            "HARNESS_ERROR: harness error: `session/prompt` failed (-32000): HTTP 503 Service Unavailable: No capacity available",
            "HARNESS_ERROR: harness error: Reconnecting... 1/5 (unexpected status 503 Service Unavailable: Service temporarily unavailable)",
            "HARNESS_ERROR: harness error: unexpected status 503 Service Unavailable: no available server",
        ] {
            let err = AdapterError::Process(format!("agent-swarm task `review` failed: {detail}")).into();
            retry.record(Some(&err));
            let delay = retry.delay(hourly).unwrap();
            assert!((270..=330).contains(&delay.as_secs()));
            retry.record(None);
            assert_eq!(retry.delay(hourly).unwrap_or(hourly), hourly);
        }
        for err in [
            http(401), http(429), http(500),
            AdapterError::Process("agent-swarm task `review` failed: HARNESS_ERROR: harness error: `session/prompt` failed (-32000): HTTP 403 Forbidden: 503 Service Unavailable".into()).into(),
            AdapterError::Process("agent-swarm task `503` failed: parse error: unexpected status 503 Service Unavailable".into()).into(),
            AdapterError::Parse("unexpected status 503 Service Unavailable".into()).into(),
            EngineError::Io(std::io::Error::other("503 Service Unavailable")),
        ] {
            retry.record(Some(&http(503)));
            assert!(retry.delay(hourly).is_some());
            retry.record(Some(&err));
            assert_eq!(retry.delay(hourly), None);
            assert_eq!(retry.failures, 0);
        }
    }

    #[tokio::test]
    async fn pending_retry_preserves_manual_config_and_shutdown_wakes() {
        let mut retry = ProviderRetry::default();
        retry.record(Some(&http(503)));
        let wait = retry.delay(Duration::from_secs(1800)).unwrap();
        let manual = Notify::new();
        let priority = Notify::new();
        let config = Notify::new();
        let (tx, mut rx) = watch::channel(false);
        for step in 0..4 {
            match step {
                0 => manual.notify_one(),
                1 => priority.notify_one(),
                2 => config.notify_one(),
                _ => tx.send(true).unwrap(),
            }
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                wait_with_config_notify(
                    wait,
                    &manual,
                    &priority,
                    &config,
                    &mut rx,
                    pending(),
                    pending(),
                ),
            )
            .await
            .unwrap();
            assert!(matches!(
                (step, result),
                (0 | 1, WaitOutcome::Ready(_))
                    | (2, WaitOutcome::ConfigChanged)
                    | (3, WaitOutcome::Shutdown)
            ));
        }
    }
    #[test]
    fn earlier_cycle_and_market_open_take_precedence_after_repeated_failures() {
        use crate::cycle_guards::compute_session_aware_sleep_duration_at;
        use crate::permission::ScheduleMode;
        let open = compute_session_aware_sleep_duration_at(
            3600,
            1800,
            3600,
            ScheduleMode::Legacy16h,
            false,
            "2026-12-28T14:29:40Z".parse().unwrap(),
        );
        assert_eq!(open, Duration::from_secs(20));
        let mut retry = ProviderRetry::default();
        for _ in 0..8 {
            retry.record(Some(&http(503)));
            for earlier in [open, Duration::from_secs(60)] {
                assert_eq!(retry.delay(earlier), Some(earlier));
            }
        }
        assert_eq!(
            retry.delay(Duration::from_secs(900)),
            Some(Duration::from_secs(900))
        );
    }
    #[test]
    fn daemon_preserves_short_desk_error_floor_and_next_open() {
        let mut cfg = crate::config::AgentConfig {
            interval_seconds: 60,
            closed_interval_seconds: 1800,
            ..Default::default()
        };
        cfg.risk_overrides.allow_extended_hours = Some(false);
        let during = "2026-12-28T15:00:00Z".parse().unwrap();
        let before = "2026-12-28T14:29:40Z".parse().unwrap();
        let mut retry = ProviderRetry::default();
        for (idx, secs) in [60, 60, 60, 80, 160, 300, 300].into_iter().enumerate() {
            retry.record(Some(&http(503)));
            let count = idx as u32 + 1;
            assert_eq!(
                retry.cycle_wait(&cfg, during, count),
                Duration::from_secs(secs)
            );
            assert_eq!(
                retry.cycle_wait(&cfg, before, count),
                Duration::from_secs(20)
            );
        }
        retry.record(None);
        assert_eq!(retry.cycle_wait(&cfg, during, 0), Duration::from_secs(60));
        retry.record(Some(&http(503)));
        cfg.interval_seconds = 3600;
        assert!((270..=330).contains(&retry.cycle_wait(&cfg, during, 1).as_secs()));
        retry.record(Some(&http(429)));
        assert_eq!(retry.cycle_wait(&cfg, during, 2), Duration::from_secs(3600));
    }

    #[test]
    fn mixed_failures_keep_the_error_floor_without_missing_market_open() {
        let mut retry = ProviderRetry::default();
        for _ in 0..5 {
            retry.record(Some(&http(500)));
        }
        retry.record(Some(&http(503)));
        assert_eq!(retry.failures, 1);
        let earliest = retry_delay(retry.failures, 0);
        assert_eq!(earliest.as_secs(), 270);
        assert_eq!(
            bounded_wait(earliest, Duration::from_secs(1800), 6).as_secs(),
            300
        );
        assert_eq!(
            bounded_wait(earliest, Duration::from_secs(20), 6).as_secs(),
            20
        );
        let cfg = crate::config::AgentConfig {
            interval_seconds: 60,
            ..Default::default()
        };
        let during = "2026-12-28T15:00:00Z".parse().unwrap();
        assert_eq!(retry.cycle_wait(&cfg, during, 6).as_secs(), 300);
    }
}
