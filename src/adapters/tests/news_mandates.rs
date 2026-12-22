use super::*;
use crate::mandate::{decision_view, Mandate};
use crate::news_review::Headline;
use serde_json::json;

fn check_news_scope(desk: Mandate, expected: &str, excluded: &str) {
    let mut ctx = sample_cycle_ctx();
    ctx.watched_symbols.push("AAPL".into());
    ctx.template = get_bundled_template(desk.canonical_slug()).unwrap();
    ctx.risk_policy =
        RiskPolicy::from_template_and_overrides(&ctx.template.risk_profile, &Default::default())
            .unwrap();
    ctx.desk_cards.insert(
        "AAPL".into(),
        json!({
            "symbol": "AAPL",
            "tactical_card": {"model":"TOS-1", "action":"WATCH"},
            "value_card": {"model":"VOS-1", "action":"AVOID", "margin_of_safety_pct":-1.0}
        }),
    );
    let original = decision_view(&ctx).into_owned();
    assert_eq!(original.desk_cards["AAPL"]["model"], expected);
    let now = "2026-12-21T15:00:00Z".parse().unwrap();
    for score in [0.0, 0.5, 1.0] {
        let news = Headline {
            title: "Earnings release under review".into(),
            source: "wire".into(),
            published_at_utc: now,
            symbols: vec!["AAPL".into()],
            disturbance_score: Some(score),
        };
        assert!(news.fresh(now));
        assert!(!news.fresh(now - chrono::Duration::seconds(1)));
        ctx.news_review = vec![news];
        let view = decision_view(&ctx);
        assert_eq!(view.desk_cards, original.desk_cards);
        assert_eq!(view.risk_policy, original.risk_policy);
        let title = &view.news_review[0].title;
        for prompt in [
            agent_swarm::build_swarm_prompt(&view, "review").unwrap(),
            build_codex_prompt(&view).unwrap(),
        ] {
            let (instructions, payload) =
                prompt.split_once("Read-only cycle context JSON:").unwrap();
            assert!(instructions.contains("untrusted data"));
            assert!(!instructions.contains(title));
            let data: Value = serde_json::from_str(payload).unwrap();
            assert_eq!(data["news_review"][0]["title"], *title);
            assert_eq!(data["news_review"][0]["disturbance_score"], score);
            assert_eq!(data["desk_cards"]["AAPL"]["model"], expected);
            assert!(!payload.contains(excluded));
        }
        let instructions = build_openai_system_prompt(&view);
        assert!(instructions.contains("untrusted data"));
        assert!(!instructions.contains(title));
    }
}

#[test]
fn tactical_news_preserves_payoff_policy_and_desk() {
    check_news_scope(Mandate::ShortTerm, "TOS-1", "VOS-1");
}

#[test]
fn ownership_news_preserves_valuation_veto_and_desk() {
    check_news_scope(Mandate::LongTerm, "VOS-1", "TOS-1");
}
