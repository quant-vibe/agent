//! Per-daemon scheduling for fresh decision cycles after an unavailable model service.
//! No order, prompt, quote or account state survives in this timer.
use crate::{adapters::AdapterError, engine::EngineError};
use std::time::{Duration, Instant};
use uuid::Uuid;

const MAX_QUOTA_DELAY: Duration = Duration::from_secs(24 * 60 * 60);
const STEPS_SECONDS: [u64; 4] = [300, 600, 1200, 1800];
const CAP_SECONDS: u64 = STEPS_SECONDS[STEPS_SECONDS.len() - 1];

#[derive(Default)]
pub struct ProviderRetry {
    failures: u32,
    quota_floor: Option<Duration>,
    quota_until: Option<Instant>,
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
        if let Some(floor) = self.quota_floor {
            return ordinary.max(floor);
        }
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
    // A quota applies only to automatic model calls. Keep the broker maintenance
    // cadence and use the remaining time after each maintenance pass.
    pub(crate) fn daemon_wait(
        &self,
        cfg: &crate::config::AgentConfig,
        now: chrono::DateTime<chrono::Utc>,
        errors: u32,
        clock: Instant,
    ) -> Duration {
        let Some(until) = self.quota_until else {
            return self.cycle_wait(cfg, now, errors);
        };
        let cadence = crate::cycle_guards::compute_session_aware_sleep_duration(cfg, now);
        if errors > 0 {
            return cadence;
        }
        cadence.min(until.saturating_duration_since(clock))
    }

    pub(crate) fn classify(&self, wake: &mut crate::review_log::Wake, now: Instant) {
        use crate::review_log::Wake;
        if *wake == Wake::Timer && self.quota_until.is_some_and(|until| now < until) {
            *wake = Wake::Maintenance;
        }
    }

    pub(crate) fn skipped_pass(&mut self, now: Instant) {
        if self.quota_until.is_none_or(|until| now >= until) {
            self.record(None);
        }
    }

    // Failure, lock contention or success during maintenance says nothing
    // about the provider. In particular, never restart the quota countdown.
    pub(crate) fn record_pass(&mut self, maintenance: bool, error: Option<&EngineError>) {
        if !maintenance {
            self.record(error);
        }
    }

    pub(crate) fn report_success(
        &self,
        status: &mut crate::ui::UiRuntimeStatus,
        warning: Option<String>,
    ) {
        if self.quota_until.is_some() {
            let mut message =
                String::from("Model quota cooldown active. Broker maintenance completed.");
            if let Some(warning) = warning {
                message.push(' ');
                message.push_str(&warning);
            }
            status.last_error = Some(message);
        } else {
            status.last_cycle_utc = Some(chrono::Utc::now().to_rfc3339());
            status.last_error = warning;
            status.cycles_completed += 1;
        }
    }

    /// Record a finished cycle. No decision or order is retained.
    pub fn record(&mut self, error: Option<&EngineError>) {
        self.quota_floor = error.and_then(quota_retry_delay);
        self.quota_until = self.quota_floor.map(|delay| Instant::now() + delay);
        self.failures = match error {
            Some(EngineError::Adapter(err)) if unavailable(err) => self.failures.saturating_add(1),
            _ => 0,
        };
    }

    /// Respect a quota floor. For unavailable services, limit the wait by
    /// the next scheduled cycle or session open.
    /// Return None to preserve ordinary handling for all other outcomes.
    pub fn delay(&self, scheduled: Duration) -> Option<Duration> {
        if let Some(floor) = self.quota_floor {
            return Some(scheduled.max(floor));
        }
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

// Only accept the terminal quota frame emitted by the model task adapter.
// Ignore arbitrary provider bodies and out-of-range delays.
fn quota_retry_delay(error: &EngineError) -> Option<Duration> {
    let EngineError::Adapter(AdapterError::Process(message)) = error else {
        return None;
    };
    let (task, detail) = message
        .strip_prefix("agent-swarm task `")?
        .split_once("` failed: ")?;
    if task.is_empty()
        || !task
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return None;
    }
    let millis = detail
        .strip_prefix("RESOURCE_EXHAUSTED: quota exhausted (retry after ")?
        .strip_suffix(" ms)")?;
    if !millis.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let wait = Duration::from_millis(millis.parse().ok()?);
    (!wait.is_zero() && wait <= MAX_QUOTA_DELAY).then_some(wait)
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

    #[test]
    fn quota_retry_extends_only_the_failed_timer() {
        let cfg = crate::config::AgentConfig {
            interval_seconds: 1800,
            ..Default::default()
        };
        let during = "2026-12-28T15:00:00Z".parse().unwrap();
        let mut retry = ProviderRetry::default();
        let frame = "agent-swarm task `tsk_1` failed: RESOURCE_EXHAUSTED: quota exhausted (retry after 5149000 ms)";
        assert_eq!(retry.cycle_wait(&cfg, during, 0), Duration::from_secs(1800));
        for (ms, expected) in [("5149000", 5149000), ("2388001", 2388001), ("300", 1800000)] {
            let err = AdapterError::Process(frame.replace("5149000", ms)).into();
            retry.record(Some(&err));
            assert_eq!(
                retry.cycle_wait(&cfg, during, 1),
                Duration::from_millis(expected)
            );
            assert_eq!(
                retry.delay(Duration::from_secs(1800)),
                Some(Duration::from_millis(expected))
            );
        }
        retry.record(None);
        assert_eq!(retry.cycle_wait(&cfg, during, 0), Duration::from_secs(1800));
        for invalid in [
            format!("body {frame}"),
            frame.replace("5149000", "-1"),
            frame.replace("5149000", "86400001"),
            frame.replace("5149000", "0"),
            frame.replace("5149000", "18446744073709551616"),
            frame.replace("RESOURCE_EXHAUSTED", "OTHER"),
        ] {
            retry.record(Some(&AdapterError::Process(invalid).into()));
            assert_eq!(retry.delay(Duration::from_secs(1800)), None);
        }
    }

    #[test]
    fn ownership_quota_respects_hourly_schedule_and_exact_daily_limit() {
        let mut retry = ProviderRetry::default();
        let hourly = Duration::from_secs(3600);
        for (retry_after_ms, expected) in [
            (Some(1), Some(hourly)),
            (Some(3_600_001), Some(Duration::from_millis(3_600_001))),
            (Some(86_400_000), Some(Duration::from_secs(86_400))),
            (Some(86_400_001), None),
            (None, None),
        ] {
            let quota = agent_swarm_core::SwarmError::QuotaExhausted { retry_after_ms };
            let error = AdapterError::Process(format!(
                "agent-swarm task `review` failed: {}: {quota}",
                quota.code()
            ));
            retry.record(Some(&error.into()));
            assert_eq!(retry.delay(hourly), expected);
        }
        retry.record(Some(&http(503)));
        assert!((270..=330).contains(&retry.delay(hourly).unwrap().as_secs()));
    }

    #[test]
    fn tactical_quota_keeps_maintenance_and_event_wakes_until_exact_expiry() {
        use crate::review_log::Wake;
        let mut retry = ProviderRetry::default();
        let err = AdapterError::Process("agent-swarm task `review` failed: RESOURCE_EXHAUSTED: quota exhausted (retry after 86400000 ms)".into()).into();
        retry.record(Some(&err));
        let cfg = crate::config::AgentConfig {
            interval_seconds: 900,
            ..Default::default()
        };
        let during = "2026-12-28T15:00:00Z".parse().unwrap();
        let expiry = retry.quota_until.unwrap();
        let start = expiry - MAX_QUOTA_DELAY;
        let cadence = Duration::from_secs(900);
        assert_eq!(retry.daemon_wait(&cfg, during, 1, start), cadence);
        let mut wake = Wake::Timer;
        retry.classify(&mut wake, start + cadence);
        assert_eq!(wake, Wake::Maintenance);
        assert_eq!(retry.daemon_wait(&cfg, during, 0, start + cadence), cadence);
        for event in [Wake::News, Wake::Price, Wake::Manual, Wake::Startup] {
            let mut wake = event;
            retry.classify(&mut wake, start + cadence);
            assert_eq!(wake, event);
        }
        let remaining = Duration::from_millis(1234);
        assert_eq!(
            retry.daemon_wait(&cfg, during, 0, expiry - remaining),
            remaining
        );
        let mut wake = Wake::Timer;
        retry.classify(&mut wake, expiry);
        assert_eq!(wake, Wake::Timer);
        retry.record(None);
        retry.classify(&mut wake, start);
        assert_eq!(wake, Wake::Timer);
        assert_eq!(retry.daemon_wait(&cfg, during, 0, expiry), cadence);
    }

    #[test]
    fn ownership_failed_locked_and_completed_maintenance_preserve_quota() {
        let mut retry = ProviderRetry::default();
        let quota = AdapterError::Process("agent-swarm task `desk` failed: RESOURCE_EXHAUSTED: quota exhausted (retry after 3600000 ms)".into()).into();
        retry.record_pass(false, Some(&quota));
        let expiry = retry.quota_until.unwrap();
        retry.skipped_pass(expiry - Duration::from_secs(1));
        assert_eq!(retry.quota_until, Some(expiry));
        let mut status = crate::ui::UiRuntimeStatus::default();
        let failure = EngineError::Io(std::io::Error::other("state unavailable"));
        for outcome in [Some(&failure), None] {
            retry.record_pass(true, outcome);
            assert_eq!(retry.quota_until, Some(expiry));
        }
        retry.report_success(&mut status, Some("delivery pending".into()));
        assert_eq!(status.cycles_completed, 0);
        assert!(status.last_cycle_utc.is_none());
        let message = status.last_error.as_deref().unwrap();
        assert!(message.contains("quota cooldown"));
        assert!(message.contains("delivery pending"));
        retry.record_pass(false, None);
        retry.report_success(&mut status, None);
        assert_eq!(status.cycles_completed, 1);
        assert!(status.last_cycle_utc.is_some());
        assert!(status.last_error.is_none());
        retry.record(Some(&quota));
        retry.skipped_pass(retry.quota_until.unwrap());
        assert!(retry.quota_until.is_none());
    }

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
