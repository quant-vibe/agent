//! The daemon admits one wake per sleep. Dropping the remaining futures cancels
//! in-flight reads before a new cycle can run.
use crate::review_log::Wake;
use crate::{
    config::AgentConfig,
    engine::is_kill_switch_active,
    news_review::{Headline, Watcher},
    price_review::{Events, Hit},
    ui_config::UiOverridesStore,
};
use std::{future::Future, time::Duration};
use tokio::sync::{watch, Notify};

pub(crate) fn enabled(cfg: &AgentConfig, store: &UiOverridesStore, revision: &str) -> bool {
    Watcher::enabled(store, revision) && !is_kill_switch_active(cfg)
}

pub(crate) enum WaitOutcome {
    Shutdown,
    ConfigChanged,
    Ready(Events),
}

#[cfg(test)]
pub(crate) async fn wait(
    schedule: Duration,
    manual: &Notify,
    shutdown: &mut watch::Receiver<bool>,
    news: impl Future<Output = Vec<Headline>>,
    prices: impl Future<Output = Vec<Hit>>,
) -> Option<Events> {
    let never_priority = Notify::new();
    let never_config = Notify::new();
    match wait_with_config_notify(
        schedule,
        manual,
        &never_priority,
        &never_config,
        shutdown,
        news,
        prices,
    )
    .await
    {
        WaitOutcome::Ready(events) => Some(events),
        WaitOutcome::Shutdown | WaitOutcome::ConfigChanged => None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn wait_with_config_notify(
    schedule: Duration,
    manual: &Notify,
    priority: &Notify,
    config_changed: &Notify,
    shutdown: &mut watch::Receiver<bool>,
    news: impl Future<Output = Vec<Headline>>,
    prices: impl Future<Output = Vec<Hit>>,
) -> WaitOutcome {
    if *shutdown.borrow() {
        return WaitOutcome::Shutdown;
    }
    tokio::select! {
        biased;
        res = shutdown.changed() => {
            if res.is_err() || *shutdown.borrow() {
                WaitOutcome::Shutdown
            } else {
                WaitOutcome::ConfigChanged
            }
        }
        _ = config_changed.notified() => WaitOutcome::ConfigChanged,
        _ = manual.notified() => WaitOutcome::Ready(Events { wake: Wake::Manual, ..Default::default() }),
        _ = priority.notified() => WaitOutcome::Ready(Events { wake: Wake::Manual, ..Default::default() }),
        hits = prices => WaitOutcome::Ready(Events { wake: Wake::Price, prices: hits, ..Default::default() }),
        items = news => WaitOutcome::Ready(Events { wake: Wake::News, news_review: items, ..Default::default() }),
        _ = tokio::time::sleep(schedule) => WaitOutcome::Ready(Events { wake: Wake::Timer, ..Default::default() }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    #[tokio::test]
    async fn timer_manual_and_shutdown_remain_independent_of_market_reads() {
        let (tx, mut rx) = watch::channel(false);
        let run = Notify::new();
        let deadline = Duration::from_secs(1);
        let fallback = tokio::time::timeout(
            deadline,
            wait(
                Duration::from_millis(5),
                &run,
                &mut rx,
                pending(),
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(fallback.wake, Wake::Timer);
        assert!(fallback.news_review.is_empty() && fallback.prices.is_empty());
        run.notify_one();
        let wake = tokio::time::timeout(
            deadline,
            wait(
                Duration::from_secs(1800),
                &run,
                &mut rx,
                pending(),
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(wake.wake, Wake::Manual);
        assert!(wake.news_review.is_empty() && wake.prices.is_empty());
        run.notify_one();
        tx.send(true).unwrap();
        assert!(wait(deadline, &run, &mut rx, pending(), pending())
            .await
            .is_none());
    }

    #[test]
    fn price_and_news_share_pause_revision_corruption_and_kill_switch_guards() {
        let dir = tempfile::tempdir().unwrap();
        let kill = dir.path().join("stop");
        let store = UiOverridesStore::new(dir.path().join("config.json"));
        let cfg = AgentConfig {
            kill_switch_file: Some(kill.to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(enabled(&cfg, &store, ""));
        std::fs::write(&kill, b"").unwrap();
        assert!(!enabled(&cfg, &store, ""));
        std::fs::remove_file(kill).unwrap();
        let mut ov = store.load().unwrap();
        ov.paused = true;
        store.save(&ov).unwrap();
        assert!(!enabled(
            &cfg,
            &store,
            &store.load().unwrap().updated_at_utc
        ));
        ov.paused = false;
        store.save(&ov).unwrap();
        assert!(!enabled(&cfg, &store, ""));
        assert!(enabled(&cfg, &store, &store.load().unwrap().updated_at_utc));
        std::fs::write(store.path(), b"{").unwrap();
        assert!(!enabled(&cfg, &store, ""));
    }

    #[tokio::test]
    async fn wait_with_config_notify_handles_config_change_and_dropped_shutdown_sender() {
        let manual = Notify::new();
        let priority = Notify::new();
        let config_changed = Notify::new();
        let (tx, mut rx) = watch::channel(false);

        config_changed.notify_one();
        let outcome = wait_with_config_notify(
            Duration::from_secs(30),
            &manual,
            &priority,
            &config_changed,
            &mut rx,
            std::future::pending(),
            std::future::pending(),
        )
        .await;
        assert!(matches!(outcome, WaitOutcome::ConfigChanged));

        drop(tx);
        let outcome = wait_with_config_notify(
            Duration::from_secs(30),
            &manual,
            &priority,
            &config_changed,
            &mut rx,
            std::future::pending(),
            std::future::pending(),
        )
        .await;
        assert!(matches!(outcome, WaitOutcome::Shutdown));
    }
}
