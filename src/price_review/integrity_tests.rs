use super::*;
use serde_json::json;

#[test]
fn changing_sources_reanchors_without_waking_or_losing_levels() {
    let now: DateTime<Utc> = "2026-12-22T15:00:00Z".parse().unwrap();
    let px = |s| Price::from_str_exact(s).unwrap();
    let plan = Baseline {
        entries: BTreeMap::from([(
            "SPY".to_owned(),
            Entry {
                start: Some(Observation {
                    price: px("100"),
                    at: now,
                    source: "primary".into(),
                }),
                decision_price: Some(px("100")),
                watched: true,
                local: true,
                levels: Levels::default(),
            },
        )]),
        captured: now,
        age: 30,
        bps: 300,
        interval: Duration::from_secs(30),
    };
    let row: Investment =
        serde_json::from_value(json!({"asset_type":"equity","symbol":"SPY","key_metrics":[
        {"label":"review_above","value":"106"},{"label":"review_below","value":"98"}]}))
        .unwrap();
    let mut scope = plan.arm(&[row], ScheduleMode::Hours23_5, false).unwrap();
    for (sec, src, price, expected) in [
        (1, "secondary", "105", None),
        (2, "secondary", "106", Some(Reason::ReviewAbove)),
        (3, "primary", "97", None),
        (4, "primary", "97", None),
        (5, "primary", "94.09", Some(Reason::LargeMove)),
    ] {
        let time = now + chrono::Duration::seconds(sec);
        let quotes = BTreeMap::from([(
            "SPY".into(),
            json!({"source":src,"price":price,"as_of_utc":time}),
        )]);
        let log =
            crate::review_log::tests::capture(|| scope.establish_missing_baselines(&quotes, time));
        assert_eq!(log.contains("source_changed"), matches!(sec, 1 | 3));
        let hits = scope.hits(&quotes, time);
        assert_eq!(hits.first().map(|v| v.reason), expected);
    }
}
