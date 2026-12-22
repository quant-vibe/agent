//! Opt-in platform probes. These call only the authenticated watchlist, quotes
//! and read-only intelligence tools. No broker or inference adapter is built.
//! Requires an open trading session, a fresh news feed, and moving liquid symbols.
use crate::{
    config::AgentConfig,
    cycle_wake,
    decimal::FixedDecimal,
    engine::fetch_quotes_chunked,
    news_review::{Headline, Scope as NewsScope, Watcher as NewsWatcher},
    permission::ScheduleMode,
    price_review::{Baseline, Request, Watcher as PriceWatcher},
    quantvibe_client::QuantVibeClient,
    ui_config::UiOverridesStore,
    wire::AutoTradeReviewedInvestmentProto,
};
use chrono::Utc;
use std::{env, future::pending, time::Duration};
use tokio::sync::{watch, Notify};

pub(crate) fn config() -> (AgentConfig, QuantVibeClient) {
    let mut cfg = AgentConfig::parse_txtpb(
        "adapter: \"agent_acp\"\nprice_review_poll_seconds: 15\nnews_review_poll_seconds: 15",
    )
    .unwrap();
    cfg.agent_id = env::var("QUANTVIBE_AGENT_ID").expect("agent ID");
    cfg.api_base_url = env::var("QUANTVIBE_API_BASE_URL").expect("platform URL");
    let client = QuantVibeClient::from_config(
        &cfg,
        Some(env::var("QUANTVIBE_API_KEY").expect("platform read key")),
    )
    .unwrap();
    (cfg, client)
}

#[tokio::test]
async fn live_news_poll_wakes_with_a_fresh_matching_headline() {
    let (mut cfg, client) = config();
    let response = client.latest_news_feed().await.unwrap();
    let items = response["result"]["structuredContent"]["items"]
        .as_array()
        .unwrap();
    // Subscribe to terms already on the wire to exercise a real match without
    // depending on a particular issuer reporting earnings during the probe.
    cfg.news_review_terms = items
        .iter()
        .filter_map(|v| serde_json::from_value::<Headline>(v.clone()).ok())
        .filter(|h| h.fresh(Utc::now()))
        .filter_map(|h| {
            h.title
                .split_whitespace()
                .find(|w| {
                    w.len() >= 4
                        && w.len() <= 40
                        && w.bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_uppercase())
                })
                .map(str::to_owned)
        })
        .take(24)
        .collect();
    assert!(!cfg.news_review_terms.is_empty());
    cfg.news_review_material_only = true;
    let watched = client
        .get_agent_watchlist_and_focus(&cfg.agent_id)
        .await
        .unwrap()
        .symbols;
    assert!(!watched.is_empty());
    let scope = NewsScope::new(
        &cfg,
        &watched,
        &Default::default(),
        ScheduleMode::Hours23_5,
        true,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = UiOverridesStore::new(dir.path().join("settings.json"));
    let mut watcher = NewsWatcher::default();
    let (_tx, mut shutdown) = watch::channel(false);
    let events = cycle_wake::wait(
        Duration::from_secs(90),
        &Notify::new(),
        &mut shutdown,
        watcher.wait(Some((&client, &scope)), &store, "", &cfg),
        pending(),
    )
    .await
    .unwrap();
    assert!(
        !events.news_review.is_empty(),
        "no matching fresh headlines during probe"
    );
    assert!(events.prices.is_empty());
    assert!(events.news_review.iter().all(|h| h.fresh(Utc::now())));
}

#[tokio::test]
async fn live_watchlist_quote_poll_confirms_membership_before_wake() {
    let (cfg, client) = config();
    let watched = client
        .get_agent_watchlist_and_focus(&cfg.agent_id)
        .await
        .unwrap()
        .symbols;
    assert!(!watched.is_empty());
    let mut ctx = super::tests::sample_cycle_ctx();
    ctx.quotes = fetch_quotes_chunked(&client, &watched).await.unwrap();
    let now = Utc::now();
    ctx.price_review = Request::new(&cfg, &watched, vec![], true, now);
    let rows: Vec<AutoTradeReviewedInvestmentProto> = ctx
        .quotes
        .iter()
        .filter_map(|(symbol, q)| {
            let px = crate::adapters::extract_quote_price(q)?;
            let cent = FixedDecimal::from_str_exact("0.01").unwrap();
            serde_json::from_value(
                serde_json::json!({"symbol":symbol,"asset_type":"equity","key_metrics":[
                    {"label":"review_above","value":px.checked_add(cent).ok()?.to_string()},
                    {"label":"review_below","value":px.checked_sub(cent).ok()?.to_string()}
                ]}),
            )
            .ok()
        })
        .collect();
    let scope = Baseline::capture(
        &cfg,
        &ctx,
        now,
        crate::price_review::market_samples(
            &ctx.quotes,
            now,
            ctx.risk_policy.max_quote_age_seconds,
        ),
    )
    .unwrap()
    .arm(&rows, ScheduleMode::Hours23_5, true)
    .expect("fresh watchlist prices");
    let source = (client, scope);
    let dir = tempfile::tempdir().unwrap();
    let store = UiOverridesStore::new(dir.path().join("settings.json"));
    let mut watcher = PriceWatcher::default();
    let (_tx, mut shutdown) = watch::channel(false);
    let events = cycle_wake::wait(
        Duration::from_secs(240),
        &Notify::new(),
        &mut shutdown,
        pending(),
        watcher.wait(Some(&source), &cfg, &store, ""),
    )
    .await
    .unwrap();
    assert!(
        !events.prices.is_empty(),
        "no new one-cent move in the watchlist during probe"
    );
    assert!(events.news_review.is_empty());
    for h in events.prices {
        assert!(watched.contains(&h.symbol) && h.as_of_utc > now);
        let level = h.level.unwrap();
        assert!(
            (level > h.baseline && h.observed >= level)
                || (level < h.baseline && h.observed <= level)
        );
    }
}
