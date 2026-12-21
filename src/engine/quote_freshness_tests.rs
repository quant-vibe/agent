use super::*;

pub(crate) fn apply(
    timestamp: Option<&str>,
    platform: Option<Value>,
) -> (Option<Value>, Option<GroundTruthPackProto>) {
    // Paper book observed on Dec 21. Vary the event time around the freshness boundary.
    let symbol = "BRK.B";
    let quote = LiveQuote {
        symbol: symbol.into(),
        bid_price: Some(FixedDecimal::from_str_exact("549.59").unwrap()),
        ask_price: Some(FixedDecimal::from_str_exact("576.73").unwrap()),
        last_price: Some(FixedDecimal::from_str_exact("576.42").unwrap()),
        timestamp_utc: timestamp.map(str::to_owned),
    };
    let mut quotes = BTreeMap::new();
    if let Some(value) = platform {
        quotes.insert(symbol.into(), value);
    }
    let mut truth = BTreeMap::new();
    apply_broker_quotes(
        BTreeMap::from([(symbol.into(), quote)]),
        &mut quotes,
        &mut truth,
        &BTreeMap::new(),
        BTreeSet::new(),
        "2026-12-21T15:41:44.424796805Z".parse().unwrap(),
        300,
        true,
    );
    (quotes.remove(symbol), truth.remove(symbol))
}

#[test]
fn expired_books_cannot_replace_or_create_decision_inputs() {
    for stamp in [
        None,
        Some(""),
        Some("invalid"),
        Some("2026-12-21T15:36:44.424796804Z"),
        Some("2026-12-21T15:41:44.424796806Z"),
    ] {
        let existing = serde_json::json!({"source":"daily_parquet"});
        for original in [None, Some(existing.clone())] {
            let (quote, truth) = apply(stamp, original.clone());
            assert_eq!(quote, original, "{stamp:?}");
            assert!(truth.is_none(), "{stamp:?}");
        }
    }
}

#[test]
fn boundary_book_preserves_market_timestamp() {
    let stamp = "2026-12-21T15:36:44.424796805Z";
    let (quote, truth) = apply(Some(stamp), None);
    assert_eq!(quote.unwrap()["as_of_utc"], stamp);
    let pack = truth.unwrap();
    assert_eq!(pack.as_of_utc, stamp);
    assert_eq!(pack.numeric_ground_truth["bid_price"], 549.59);
    assert_eq!(pack.numeric_ground_truth["ask_price"], 576.73);
}

#[test]
fn future_and_expired_platform_quotes_require_refresh() {
    let now = "2026-12-21T15:41:44.424796805Z".parse().unwrap();
    for stamp in [
        "2026-12-21T15:36:44.424796804Z",
        "2026-12-21T15:41:44.424796806Z",
    ] {
        assert!(quote_needs_broker_refresh(
            &serde_json::json!({"as_of_utc":stamp}),
            now,
            300
        ));
    }
}
