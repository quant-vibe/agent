use super::*;
use crate::mandate::{decision_view, Mandate};

fn common_bytes(a: &str, b: &str) -> usize {
    a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count()
}

fn contract_precedes_changing_context(desk: Mandate, scope: &str) {
    let mut ctx = sample_cycle_ctx();
    ctx.template = get_bundled_template(desk.canonical_slug()).unwrap();
    ctx.risk_policy =
        RiskPolicy::from_template_and_overrides(&ctx.template.risk_profile, &Default::default())
            .unwrap();
    let render = |ctx: &CycleContext| {
        agent_swarm::build_swarm_prompt(&decision_view(ctx), "strict").unwrap()
    };
    let first = render(&ctx);
    ctx.benchmark_symbol = "QQQ".to_owned();
    let second = render(&ctx);
    let contract = decision_output_contract_prompt("strict");
    let without_contract = |p: &str| p.replacen(&contract, "", 1);
    let bytes = common_bytes(&first, &second);
    assert_eq!(
        bytes,
        common_bytes(&without_contract(&first), &without_contract(&second)) + contract.len()
    );
    for p in [&first, &second] {
        assert_eq!(p.matches(&contract).count(), 1);
        assert!(p.find(&contract).unwrap() < p.find(scope).unwrap());
        assert!(p.contains("explicit-null schema hygiene"));
        assert!(!p.contains("starter-entry sleeve"));
        assert!(!p.contains("2.5x ATR_14"));
        let payload = p.split_once("Read-only cycle context JSON:").unwrap().1;
        let data: serde_json::Value = serde_json::from_str(payload).unwrap();
        assert_eq!(
            data["risk_policy"],
            serde_json::to_value(&ctx.risk_policy).unwrap()
        );
    }
}

#[test]
fn tactical_contract_extends_common_prefix_without_new_sizing() {
    contract_precedes_changing_context(Mandate::ShortTerm, "TACTICAL ONLY");
}
#[test]
fn ownership_contract_extends_common_prefix_without_new_sizing() {
    contract_precedes_changing_context(Mandate::LongTerm, "MULTI-QUARTER ONLY");
}
