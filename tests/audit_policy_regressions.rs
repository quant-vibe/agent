// SPDX-License-Identifier: Apache-2.0
// Copyright (c) QuantVibe Contributors.

//! Zero-mock regression tests for audit fixes across `permission`, `approvals`,
//! `cedar_guard`, `mandate`, `dexter`, and `cycle_guards`.

use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, TimeZone, Utc};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quant_agent::adapters::OrderAdjustment;
use quant_agent::approvals::{
    compute_intent_sha256, is_definitive_broker_rejection, notify_pending_approval_webhook,
    ApprovalError, ApprovalMetadata, ApprovalQueue, PendingApprovalStatus,
};
use quant_agent::broker::alpaca::AlpacaBroker;
use quant_agent::broker::gateway::TradeGatewayBroker;
use quant_agent::broker::{BrokerError, MarketClock, OpenOrder};
use quant_agent::cedar_guard::{authorize_broker_order, authorize_protective_exit};
use quant_agent::config::{AgentConfig, ExecutionEnv, UploadPolicy};
use quant_agent::cycle_guards::{
    compute_session_aware_sleep_duration_at, should_preserve_agent_open_order,
    validate_discretionary_close_payoff, validate_order_adjustment_risk_bounds,
};
use quant_agent::decimal::{DecimalValue, FixedDecimal};
use quant_agent::dexter::{build_ground_truth_map, filter_cited_metrics, verify_execution_grounding};
use quant_agent::mandate::Mandate;
use quant_agent::permission::{
    classify_order_side_and_risk_effect, classify_policy_diff, compute_current_exposures,
    compute_sliding_window_totals, evaluate_permission, extract_market_regime_and_vix_with_cycle,
    extract_symbol_sector_industry, infer_us_market_session_with_mode,
    is_leveraged_or_inverse_etf, order_type_tags, resolve_effective_schedule_mode,
    AutoDemoteTriggers, ConcentrationCaps, DrawdownAutonomyTier, MarketCyclePhase, MarketSession,
    OrderPermissionInput, PermissionAction, PermissionOrderType, PermissionOutcome,
    PermissionPolicyConfig, PermissionRiskEffect, PermissionRule, PermissionSide, PolicyDiffKind,
    RegimeAutonomyAdjustment, RiskReducingPolicy, RollingVelocityBudget, RollingWindowSnapshot,
    RuntimePermissionContext, ScheduleMode, TurboModeConfig, TurboModeKind, TurboScopeMatcher,
    VelocityEntry,
};
use quant_agent::quantvibe_client::QuantVibeClient;
use quant_agent::regime_policy::MarketCycleSnapshot;
use quant_agent::risk::{
    AccountSnapshot, AssetType, OrderClass, OrderIntent, OrderSide, OrderType, PositionIntentKind,
    PositionSnapshot, RiskPolicy,
};
use quant_agent::state::{
    AgentRuntimeState, PendingExitPlan, PendingExitPlanStatus, RuntimeStateStore,
};
use quant_agent::wire::GroundTruthPackProto;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;

fn fd(s: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(s).unwrap()
}

fn eq_order(sym: &str, side: OrderSide, qty: &str, limit: Option<&str>) -> OrderIntent {
    OrderIntent {
        client_order_id: format!("cid-{sym}-{}", side.as_wire_str()),
        symbol: sym.to_string(),
        asset_type: AssetType::Equity,
        side,
        order_type: if limit.is_some() {
            OrderType::Limit
        } else {
            OrderType::Market
        },
        quantity: fd(qty),
        limit_price: limit.map(fd),
        stop_price: None,
        option_type: None,
        strike: None,
        expiration: None,
        position_intent: None,
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: None,
        take_profit_price: None,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "audit regression test".into(),
    }
}

fn opt_order(occ: &str, side: OrderSide, qty: &str, limit: &str) -> OrderIntent {
    OrderIntent {
        asset_type: AssetType::Option,
        option_type: Some("CALL".into()),
        strike: Some(fd("150")),
        expiration: Some("2026-06-19".into()),
        position_intent: Some(PositionIntentKind::BuyToOpen),
        ..eq_order(occ, side, qty, Some(limit))
    }
}

fn open_ord(
    (id, coid): (&str, &str),
    sym: &str,
    asset_type: AssetType,
    side: OrderSide,
    order_type: OrderType,
    qty: &str,
    (limit, stop): (Option<&str>, Option<&str>),
) -> OpenOrder {
    OpenOrder {
        broker_order_ref: id.into(),
        client_order_id: coid.into(),
        symbol: sym.into(),
        asset_type,
        side,
        order_type,
        quantity: fd(qty),
        filled_quantity: FixedDecimal::ZERO,
        remaining_quantity: fd(qty),
        notional: None,
        limit_price: limit.map(fd),
        stop_price: stop.map(fd),
        status: "new".into(),
        order_class: None,
        time_in_force: Some("day".into()),
        submitted_at_utc: None,
        parent_order_id: None,
    }
}

fn pos(sym: &str, asset_type: AssetType, qty: &str, avg_cost: &str, mark: &str) -> PositionSnapshot {
    let q = fd(qty);
    let c = fd(avg_cost);
    let m = fd(mark);
    let mult = asset_type.contract_multiplier();
    let mv = q.checked_mul(m).unwrap().checked_mul(mult).unwrap();
    let pnl = q
        .checked_mul(m.checked_sub(c).unwrap())
        .unwrap()
        .checked_mul(mult)
        .unwrap();
    PositionSnapshot {
        symbol: sym.into(),
        asset_type,
        quantity: q,
        avg_cost: c,
        mark_price: m,
        market_value: mv,
        unrealized_pnl: pnl,
        option_type: None,
        strike: None,
        expiration: None,
    }
}

fn base_perm_input<'a>(order: &'a OrderIntent, notional: &str) -> OrderPermissionInput<'a> {
    let n = fd(notional);
    OrderPermissionInput {
        broker_env: ExecutionEnv::Live,
        order,
        notional_usd: n,
        equity_pct: FixedDecimal::pct_ratio(n, fd("100000")).unwrap(),
        side_kind: PermissionSide::Buy,
        risk_effect: PermissionRiskEffect::RiskIncreasing,
        order_type_tags: order_type_tags(order),
        sector: Some("Technology".into()),
        industry: Some("Semiconductors".into()),
        market_session: MarketSession::Regular,
        conviction: Some(90),
        dexter_passed: true,
        dexter_checked_count: 2,
        runtime: RuntimePermissionContext {
            now_utc: Utc.with_ymd_and_hms(2026, 6, 15, 15, 0, 0).unwrap(),
            equity_nav: fd("100000"),
            live_4lock_confirmed: true,
            vix_level: Some(fd("18")),
            market_regime: Some(MarketCyclePhase::BullExpansion),
            ..RuntimePermissionContext::default()
        },
    }
}

#[test]
fn permission_occ_root_matching_velocity_exposures_and_sector() {
    let nvda_occ = "NVDA260619C00150000";
    let opt = opt_order(nvda_occ, OrderSide::Buy, "2", "5");
    let eq = eq_order("NVDA", OrderSide::Buy, "10", "100".into());

    // restricted_symbols on NVDA denies OCC option, while restricting a single OCC does not deny NVDA equity.
    let pol_root = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        restricted_symbols: vec!["NVDA".into()],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_root), &base_perm_input(&opt, "1000")).outcome,
        PermissionOutcome::Deny
    );
    let allow_all_rule = PermissionRule {
        id: "allow-all".into(),
        action: PermissionAction::AlwaysAllow,
        ..Default::default()
    };
    let pol_occ = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        restricted_symbols: vec![nvda_occ.into()],
        rules: vec![allow_all_rule.clone()],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_occ), &base_perm_input(&eq, "1000")).outcome,
        PermissionOutcome::Allow
    );
    assert_eq!(
        evaluate_permission(Some(&pol_occ), &base_perm_input(&opt, "1000")).outcome,
        PermissionOutcome::Deny
    );

    // rule.symbols & rule.exclude_symbols match OCC root.
    let pol_rule_sym = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        rules: vec![
            allow_all_rule.clone(),
            PermissionRule {
                id: "deny-nvda-family".into(),
                action: PermissionAction::Deny,
                symbols: vec!["NVDA".into()],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_rule_sym), &base_perm_input(&opt, "1000")).outcome,
        PermissionOutcome::Deny
    );
    let pol_rule_excl = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        rules: vec![
            allow_all_rule,
            PermissionRule {
                id: "deny-all-except-nvda".into(),
                action: PermissionAction::Deny,
                exclude_symbols: vec!["NVDA".into()],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_rule_excl), &base_perm_input(&opt, "1000")).outcome,
        PermissionOutcome::Allow
    );

    // turbo_mode.scope.exclude_symbols matches OCC root.
    let pol_turbo = PermissionPolicyConfig {
        turbo_mode: TurboModeConfig {
            mode: TurboModeKind::Limited,
            execution_mode: PermissionAction::AlwaysAllow,
            max_order_notional_usd: Some(fd("5000")),
            scope: TurboScopeMatcher {
                asset_classes: vec![AssetType::Option],
                exclude_symbols: vec!["NVDA".into()],
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_turbo), &base_perm_input(&opt, "1000")).outcome,
        PermissionOutcome::HumanReview
    );

    // Leveraged ETF detection matches OCC root.
    assert!(is_leveraged_or_inverse_etf("SQQQ260619C00010000"));
    assert!(!is_leveraged_or_inverse_etf(nvda_occ));

    // extract_symbol_sector_industry falls back to underlying root & dash/dot aliases.
    let mut cards = BTreeMap::new();
    cards.insert(
        "BRK-B".into(),
        json!({"sector": "Financials", "industry": "Insurance"}),
    );
    let (sec, ind) = extract_symbol_sector_industry(
        "NVDA260619C00150000",
        &BTreeMap::from([(
            "NVDA".into(),
            json!({"sector": "Technology", "industry": "Semiconductors"}),
        )]),
        &BTreeMap::new(),
        &BTreeMap::new(),
    );
    assert_eq!(sec.as_deref(), Some("Technology"));
    assert_eq!(ind.as_deref(), Some("Semiconductors"));
    let (bsec, _) =
        extract_symbol_sector_industry("BRK.B", &cards, &BTreeMap::new(), &BTreeMap::new());
    assert_eq!(bsec.as_deref(), Some("Financials"));

    // compute_current_exposures aggregates equity + OCC option and leveraged ETF OCC, and saturates on overflow.
    let positions = vec![
        pos("NVDA", AssetType::Equity, "10", "100", "100"),
        pos(nvda_occ, AssetType::Option, "2", "5", "5"), // 2 * 5 * 100 = 1000
        pos("SQQQ260619C00010000", AssetType::Option, "1", "3", "3"), // 300
    ];
    let (sym_usd, _, lev_usd, gross_usd, is_novel) =
        compute_current_exposures(&positions, "NVDA", None, &BTreeMap::new());
    assert_eq!(sym_usd, fd("2000"));
    assert_eq!(lev_usd, fd("300"));
    assert_eq!(gross_usd, fd("2300"));
    assert!(!is_novel);

    let huge = FixedDecimal::from_scaled_nanos(i128::MAX - 10);
    let mut p_huge1 = pos("NVDA", AssetType::Equity, "1", "1", "1");
    p_huge1.market_value = huge;
    let mut p_huge2 = pos("NVDA", AssetType::Equity, "1", "1", "1");
    p_huge2.market_value = fd("100");
    let (sym_sat, _, _, gross_sat, _) =
        compute_current_exposures(&[p_huge1, p_huge2], "NVDA", None, &BTreeMap::new());
    assert_eq!(sym_sat.scaled_nanos(), i128::MAX);
    assert_eq!(gross_sat.scaled_nanos(), i128::MAX);

    // compute_sliding_window_totals: i64::MAX window does not panic, multiplies option by 100,
    // includes opening Sell open orders, aggregates OCC root, and saturates overflow.
    let now = Utc.with_ymd_and_hms(2026, 6, 15, 15, 0, 0).unwrap();
    let entries = vec![VelocityEntry {
        timestamp_utc: now.to_rfc3339(),
        agent_id: "a1".into(),
        execution_env: ExecutionEnv::Live,
        symbol: nvda_occ.into(),
        notional_usd: fd("1000"),
        risk_effect: PermissionRiskEffect::RiskIncreasing,
        client_order_id: "led-1".into(),
    }];
    let open = vec![
        open_ord(
            ("o1", "c1"),
            nvda_occ,
            AssetType::Option,
            OrderSide::Buy,
            OrderType::Limit,
            "2",
            (Some("4"), None),
        ), // 2 * 4 * 100 = 800
        open_ord(
            ("o2", "c2"),
            "NVDA",
            AssetType::Equity,
            OrderSide::Sell,
            OrderType::Limit,
            "5",
            (Some("100"), None),
        ), // opening short 500
    ];
    let pending_sym = BTreeMap::from([(nvda_occ.to_string(), fd("200"))]);
    let snap = compute_sliding_window_totals(
        &entries,
        &open,
        &pending_sym,
        fd("200"),
        "a1",
        ExecutionEnv::Live,
        "NVDA",
        i64::MAX,
        now,
    );
    assert_eq!(snap.symbol_notional_usd, fd("2500"));
    assert_eq!(snap.total_notional_usd, fd("2500"));
    assert_eq!(snap.order_count, 3);
}

#[test]
fn permission_anti_smurfing_equity_pct_and_auto_demote_fail_closed() {
    let ord = eq_order("AAPL", OrderSide::Buy, "30", Some("100"));
    let mut input = base_perm_input(&ord, "3000"); // 3% of 100k
    input.runtime.rolling_24h = RollingWindowSnapshot {
        total_notional_usd: fd("3000"),
        symbol_notional_usd: fd("3000"),
        order_count: 1,
    };

    // min_equity_pct escalation catches 3% + 3% = 6% >= 5%.
    let pol_min = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        rules: vec![PermissionRule {
            id: "review-5pct".into(),
            action: PermissionAction::HumanReview,
            min_equity_pct: Some(fd("0.05")),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_min), &input).outcome,
        PermissionOutcome::HumanReview
    );

    // max_equity_pct permissive rule does not match when cumulative 6% > 5%.
    let pol_max = PermissionPolicyConfig {
        default_action: Some(PermissionAction::HumanReview),
        rules: vec![PermissionRule {
            id: "allow-5pct".into(),
            action: PermissionAction::AlwaysAllow,
            max_equity_pct: Some(fd("0.05")),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_max), &input).outcome,
        PermissionOutcome::HumanReview
    );

    // Turbo max_order_equity_pct catches cumulative 24h 6% > 5%.
    let mut pol_turbo = PermissionPolicyConfig {
        turbo_mode: TurboModeConfig {
            mode: TurboModeKind::Limited,
            execution_mode: PermissionAction::AlwaysAllow,
            max_order_equity_pct: Some(fd("0.05")),
            scope: TurboScopeMatcher {
                asset_classes: vec![AssetType::Equity],
                ..Default::default()
            },
            auto_demote_on: AutoDemoteTriggers {
                auto_demote_vix_threshold: Some(fd("30")),
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    let v_smurf = evaluate_permission(Some(&pol_turbo), &input);
    assert_eq!(v_smurf.outcome, PermissionOutcome::HumanReview);
    assert_eq!(
        v_smurf.feedback.as_ref().map(|f| f.reason_code.as_str()),
        Some("CUMULATIVE_SYMBOL_CAP_EXCEEDED")
    );

    // Missing VIX while auto_demote_vix_threshold is configured fails closed (demotes).
    let mut no_vix = base_perm_input(&ord, "1000");
    no_vix.runtime.vix_level = None;
    let v_nv = evaluate_permission(Some(&pol_turbo), &no_vix);
    assert!(v_nv.turbo_demoted);
    assert_eq!(v_nv.outcome, PermissionOutcome::HumanReview);

    // Missing market_regime while auto_demote_regimes is non-empty fails closed (demotes).
    pol_turbo.turbo_mode.auto_demote_on.auto_demote_vix_threshold = None;
    pol_turbo.turbo_mode.auto_demote_on.auto_demote_regimes = vec![MarketCyclePhase::BearTrend];
    let mut no_reg = base_perm_input(&ord, "1000");
    no_reg.runtime.market_regime = None;
    let v_nr = evaluate_permission(Some(&pol_turbo), &no_reg);
    assert!(v_nr.turbo_demoted);
    assert_eq!(v_nr.outcome, PermissionOutcome::HumanReview);

    // extract_market_regime_and_vix_with_cycle prefers available MarketCycleSnapshot phase.
    let quotes = BTreeMap::from([("^VIX".into(), json!({"price": 22.5}))]);
    let cards = BTreeMap::from([("SPY".into(), json!({"market_regime": "BULL_EXPANSION"}))]);
    let mc_avail = MarketCycleSnapshot {
        available: true,
        phase: Some(MarketCyclePhase::BearTrend),
        ..Default::default()
    };
    let (ph, vix) = extract_market_regime_and_vix_with_cycle(&quotes, &cards, Some(&mc_avail));
    assert_eq!(ph, Some(MarketCyclePhase::BearTrend));
    assert_eq!(vix, Some(fd("22.5")));

    let mc_unavail = MarketCycleSnapshot {
        available: false,
        phase: Some(MarketCyclePhase::CapitulationNearBottom),
        ..Default::default()
    };
    let (ph2, _) = extract_market_regime_and_vix_with_cycle(&quotes, &cards, Some(&mc_unavail));
    assert_eq!(ph2, Some(MarketCyclePhase::BullExpansion));
}

#[test]
fn permission_concentration_protective_exit_position_intent_and_validate() {
    let sell = eq_order("AAPL", OrderSide::Sell, "50", Some("100"));
    let mut trim_in = base_perm_input(&sell, "5000");
    trim_in.side_kind = PermissionSide::Sell;
    trim_in.risk_effect = PermissionRiskEffect::RiskReducing;
    trim_in.runtime.current_symbol_position_usd = fd("12000"); // 12% -> 7% after 5k sell
    trim_in.runtime.current_sector_exposure_usd = fd("12000");
    trim_in.runtime.current_gross_exposure_usd = fd("12000");

    let pol_deny_conc = PermissionPolicyConfig {
        default_action: Some(PermissionAction::AlwaysAllow),
        risk_reducing_policy: RiskReducingPolicy {
            auto_allow_protective_exits: true,
            allow_during_kill_switch: true,
        },
        concentration_caps: ConcentrationCaps {
            max_single_name_pct: Some(fd("0.10")),
            max_sector_pct: Some(fd("0.10")),
            max_gross_exposure_pct: Some(fd("0.10")),
            allow_passive_breach_risk_reducing: false,
            on_breach: PermissionAction::Deny,
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(
        evaluate_permission(Some(&pol_deny_conc), &trim_in).outcome,
        PermissionOutcome::Allow
    );

    // Risk-increasing overflow saturates to MAX and triggers breach even when max_gross > 1.
    let buy = eq_order("AAPL", OrderSide::Buy, "1", Some("100"));
    let mut ovf_in = base_perm_input(&buy, "100");
    ovf_in.runtime.current_gross_exposure_usd = FixedDecimal::from_scaled_nanos(i128::MAX - 10);
    let mut pol_gross = pol_deny_conc.clone();
    pol_gross.concentration_caps.max_single_name_pct = None;
    pol_gross.concentration_caps.max_sector_pct = None;
    pol_gross.concentration_caps.max_gross_exposure_pct = Some(fd("2.0"));
    assert_eq!(
        evaluate_permission(Some(&pol_gross), &ovf_in).outcome,
        PermissionOutcome::Deny
    );

    // PROTECTIVE_EXIT_FAST_TRACK beats LIMITED Turbo scope mismatch and demote.
    let pol_turbo = PermissionPolicyConfig {
        risk_reducing_policy: RiskReducingPolicy {
            auto_allow_protective_exits: true,
            allow_during_kill_switch: true,
        },
        turbo_mode: TurboModeConfig {
            mode: TurboModeKind::Limited,
            execution_mode: PermissionAction::AgentDecides,
            max_order_notional_usd: Some(fd("1000")),
            scope: TurboScopeMatcher {
                sectors: vec!["Energy".into()],
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    trim_in.runtime.turbo_revoked = true;
    let v_exit = evaluate_permission(Some(&pol_turbo), &trim_in);
    assert_eq!(v_exit.outcome, PermissionOutcome::Allow);
    assert!(v_exit.turbo_demoted);

    // classify_order_side_and_risk_effect honors position_intent.
    let mut sto = eq_order("AAPL", OrderSide::Sell, "5", Some("100"));
    sto.position_intent = Some(PositionIntentKind::SellToOpen);
    assert_eq!(
        classify_order_side_and_risk_effect(&sto, fd("10")).1,
        PermissionRiskEffect::RiskIncreasing
    );
    let mut bto = eq_order("AAPL", OrderSide::Buy, "5", Some("100"));
    bto.position_intent = Some(PositionIntentKind::BuyToOpen);
    assert_eq!(
        classify_order_side_and_risk_effect(&bto, fd("-10")).1,
        PermissionRiskEffect::RiskIncreasing
    );

    // order_type_tags includes Bracket.
    let mut brk = eq_order("AAPL", OrderSide::Buy, "1", Some("100"));
    brk.order_class = Some(OrderClass::Bracket);
    assert!(order_type_tags(&brk).contains(&PermissionOrderType::Bracket));

    // validate() rejects all newly-bounded invalid configurations.
    let mut p = PermissionPolicyConfig::default();
    p.regime_adjustments.push(RegimeAutonomyAdjustment {
        phase: Some(MarketCyclePhase::BearTrend),
        min_vix: None,
        notional_scale: FixedDecimal::ONE,
        conviction_bump: -5,
        risk_increasing_floor: None,
        demote_turbo: false,
    });
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.drawdown_ladder.push(DrawdownAutonomyTier {
        min_intraday_drawdown_pct: fd("0.02"),
        min_consecutive_losses: None,
        notional_scale: FixedDecimal::ONE,
        conviction_bump: -1,
        demote_turbo: false,
        risk_increasing_floor: None,
    });
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.concentration_caps.max_gross_exposure_pct = Some(fd("-0.1"));
    assert!(p.validate().is_err());
    p.concentration_caps.max_gross_exposure_pct = Some(fd("11.0"));
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.velocity_budgets.push(RollingVelocityBudget {
        window_seconds: 604_801,
        max_auto_notional_usd: Some(fd("1000")),
        max_auto_equity_pct: None,
        max_auto_orders: None,
        max_symbol_notional_usd: None,
        on_exceed: PermissionAction::HumanReview,
        risk_reducing_exempt: true,
    });
    assert!(p.validate().is_err());
    p.velocity_budgets[0].window_seconds = 3600;
    p.velocity_budgets[0].max_auto_notional_usd = Some(fd("-1"));
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.rules.push(PermissionRule {
        id: "bad-range".into(),
        action: PermissionAction::HumanReview,
        notional_gt_usd: Some(fd("500")),
        max_notional_usd: Some(fd("400")),
        ..Default::default()
    });
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.turbo_mode.auto_demote_on.auto_demote_vix_threshold = Some(FixedDecimal::ZERO);
    assert!(p.validate().is_err());

    let mut p = PermissionPolicyConfig::default();
    p.governance.approval_ttl_seconds_equity = u64::MAX;
    assert!(p.validate().is_err());

    // ProFormaBook::new excludes agent-owned `exit_ag_*` (not gateway `exit_tp_*`/`exit_sl_*`)
    // when `exclude_order_prefix` is `Some`, and counts `exit_ag_*` when `None`.
    let nvda_pos = vec![pos("NVDA", AssetType::Equity, "5", "100", "100")];
    let ag_exit = open_ord(
        ("o-ag", "exit_ag_oco_1"),
        "NVDA",
        AssetType::Equity,
        OrderSide::Sell,
        OrderType::Limit,
        "5",
        (Some("120"), None),
    );
    let gw_exit = open_ord(
        ("o-gw", "exit_tp_gw_1"),
        "NVDA",
        AssetType::Equity,
        OrderSide::Sell,
        OrderType::Limit,
        "5",
        (Some("120"), None),
    );
    let close_nvda = eq_order("NVDA", OrderSide::Sell, "5", Some("100"));
    let book_ag_excl = quant_agent::permission::ProFormaBook::new(
        &nvda_pos,
        std::slice::from_ref(&ag_exit),
        Some("qv-12345678-"),
    );
    assert_eq!(
        book_ag_excl.classify(&close_nvda),
        (PermissionSide::Sell, PermissionRiskEffect::RiskReducing)
    );
    let book_ag_none = quant_agent::permission::ProFormaBook::new(
        &nvda_pos,
        std::slice::from_ref(&ag_exit),
        None,
    );
    assert_eq!(
        book_ag_none.classify(&close_nvda),
        (PermissionSide::Short, PermissionRiskEffect::RiskIncreasing)
    );
    let book_gw = quant_agent::permission::ProFormaBook::new(
        &nvda_pos,
        std::slice::from_ref(&gw_exit),
        Some("qv-12345678-"),
    );
    assert_eq!(
        book_gw.classify(&close_nvda),
        (PermissionSide::Short, PermissionRiskEffect::RiskIncreasing)
    );
}

#[test]
fn permission_clock_freshness_is_open_and_classify_policy_diff_complete() {
    let bad_mode_clk = MarketClock {
        schedule_mode: "bogus_mode".into(),
        ..Default::default()
    };
    assert_eq!(
        resolve_effective_schedule_mode(ScheduleMode::Hours23_5, Some(&bad_mode_clk)),
        ScheduleMode::Legacy16h
    );

    // session_phase = "regular" with is_open = false is NOT trusted (returns Closed during RTH).
    let rth = Utc.with_ymd_and_hms(2026, 6, 15, 15, 0, 0).unwrap();
    let halt_clk = MarketClock {
        timestamp_utc: rth.to_rfc3339(),
        is_open: false,
        session_phase: "regular".into(),
        schedule_mode: "23_5".into(),
        ..Default::default()
    };
    assert_eq!(
        infer_us_market_session_with_mode(rth, Some(&halt_clk), ScheduleMode::Hours23_5),
        MarketSession::Closed
    );

    // Stale clock (> 180s) falls back to calendar.
    let stale_after_hours = Utc.with_ymd_and_hms(2026, 6, 15, 20, 10, 0).unwrap(); // 16:10 EDT (AfterHours)
    let stale_clk = MarketClock {
        timestamp_utc: (stale_after_hours - ChronoDuration::seconds(300)).to_rfc3339(),
        is_open: true,
        session_phase: "regular".into(),
        schedule_mode: "23_5".into(),
        ..Default::default()
    };
    assert_eq!(
        infer_us_market_session_with_mode(
            stale_after_hours,
            Some(&stale_clk),
            ScheduleMode::Hours23_5
        ),
        MarketSession::AfterHours
    );

    // classify_policy_diff flags every single newly-inspected loosening as Loosened.
    let base = PermissionPolicyConfig {
        default_action: Some(PermissionAction::HumanReview),
        escalate_novel_symbols: true,
        min_grounded_metrics: 2,
        agent_decides_fallback: PermissionAction::Deny,
        pinned_template_sha256: Some("aaaa".into()),
        max_permission_adapt_retries: 1,
        risk_reducing_policy: RiskReducingPolicy {
            auto_allow_protective_exits: false,
            allow_during_kill_switch: false,
        },
        turbo_mode: TurboModeConfig {
            mode: TurboModeKind::Limited,
            confirm_full_turbo: false,
            execution_mode: PermissionAction::AgentDecides,
            max_symbol_daily_notional_usd: Some(fd("1000")),
            max_daily_auto_orders: Some(2),
            expires_at_utc: Some("2026-06-16T00:00:00Z".into()),
            scope: TurboScopeMatcher {
                symbols: vec!["AAPL".into()],
                exclude_symbols: vec!["GME".into()],
                ..Default::default()
            },
            auto_demote_on: AutoDemoteTriggers {
                auto_demote_vix_threshold: Some(fd("25")),
                auto_demote_regimes: vec![MarketCyclePhase::BearTrend],
                ..Default::default()
            },
            ..Default::default()
        },
        velocity_budgets: vec![RollingVelocityBudget {
            window_seconds: 86_400,
            max_auto_notional_usd: Some(fd("5000")),
            max_auto_equity_pct: None,
            max_auto_orders: None,
            max_symbol_notional_usd: None,
            on_exceed: PermissionAction::Deny,
            risk_reducing_exempt: false,
        }],
        concentration_caps: ConcentrationCaps {
            on_breach: PermissionAction::Deny,
            allow_passive_breach_risk_reducing: false,
            ..Default::default()
        },
        regime_adjustments: vec![RegimeAutonomyAdjustment {
            phase: Some(MarketCyclePhase::BearTrend),
            min_vix: None,
            notional_scale: fd("0.5"),
            conviction_bump: 10,
            risk_increasing_floor: Some(PermissionAction::HumanReview),
            demote_turbo: true,
        }],
        drawdown_ladder: vec![
            DrawdownAutonomyTier {
                min_intraday_drawdown_pct: fd("0.02"),
                min_consecutive_losses: None,
                notional_scale: fd("0.5"),
                conviction_bump: 5,
                demote_turbo: false,
                risk_increasing_floor: None,
            },
            DrawdownAutonomyTier {
                min_intraday_drawdown_pct: fd("0.02"),
                min_consecutive_losses: None,
                notional_scale: fd("0.5"),
                conviction_bump: 5,
                demote_turbo: false,
                risk_increasing_floor: None,
            },
        ],
        ..Default::default()
    };

    type PolicyLoosenCase = (&'static str, Box<dyn FnOnce(&mut PermissionPolicyConfig)>);
    let mut loosen_cases: Vec<PolicyLoosenCase> = vec![
        ("scope.symbols", Box::new(|p| p.turbo_mode.scope.symbols.push("MSFT".into()))),
        ("scope.exclude", Box::new(|p| p.turbo_mode.scope.exclude_symbols.clear())),
        ("max_symbol_daily", Box::new(|p| p.turbo_mode.max_symbol_daily_notional_usd = Some(fd("2000")))),
        ("max_daily_orders", Box::new(|p| p.turbo_mode.max_daily_auto_orders = Some(5))),
        ("expires_at_utc", Box::new(|p| p.turbo_mode.expires_at_utc = None)),
        ("auto_demote.vix", Box::new(|p| p.turbo_mode.auto_demote_on.auto_demote_vix_threshold = Some(fd("40")))),
        ("auto_demote.regimes", Box::new(|p| p.turbo_mode.auto_demote_on.auto_demote_regimes.clear())),
        ("confirm_full_turbo", Box::new(|p| p.turbo_mode.confirm_full_turbo = true)),
        ("velocity_budgets", Box::new(|p| p.velocity_budgets.clear())),
        ("conc.on_breach", Box::new(|p| p.concentration_caps.on_breach = PermissionAction::HumanReview)),
        ("conc.passive", Box::new(|p| p.concentration_caps.allow_passive_breach_risk_reducing = true)),
        ("regime_adjustments", Box::new(|p| p.regime_adjustments[0].notional_scale = fd("0.8"))),
        ("drawdown_dup_drop", Box::new(|p| { p.drawdown_ladder.pop(); })),
        ("min_grounded", Box::new(|p| p.min_grounded_metrics = 1)),
        ("fallback", Box::new(|p| p.agent_decides_fallback = PermissionAction::HumanReview)),
        ("escalate_novel", Box::new(|p| p.escalate_novel_symbols = false)),
        ("pinned_sha", Box::new(|p| p.pinned_template_sha256 = Some("bbbb".into()))),
        ("adapt_retries", Box::new(|p| p.max_permission_adapt_retries = 2)),
        ("gov.ttl", Box::new(|p| p.governance.approval_ttl_seconds_equity += 60)),
        ("gov.slippage", Box::new(|p| p.governance.max_approval_slippage_bps = 0)),
        ("gov.loosen_confirm", Box::new(|p| p.governance.require_explicit_loosen_confirm = false)),
        ("allow_kill_switch", Box::new(|p| p.risk_reducing_policy.allow_during_kill_switch = true)),
    ];
    for (label, mutate) in loosen_cases.drain(..) {
        let mut cand = base.clone();
        mutate(&mut cand);
        let diff = classify_policy_diff(&base, &cand);
        assert_eq!(
            diff.kind,
            PolicyDiffKind::Loosened,
            "case `{label}` must be classified as Loosened, got {diff:?}"
        );
    }

    let mut tight = base.clone();
    tight.turbo_mode.max_symbol_daily_notional_usd = Some(fd("500"));
    assert_eq!(classify_policy_diff(&base, &tight).kind, PolicyDiffKind::Tightened);
}

#[test]
fn cedar_guard_empty_allowlist_cap_and_protective_exit() {
    let mut cfg = AgentConfig {
        agent_id: "a1".into(),
        execution_env: ExecutionEnv::Paper,
        alpaca_paper: true,
        manage_only_configured_symbols: true,
        symbols: vec![],
        ..Default::default()
    };
    let buy = eq_order("AAPL", OrderSide::Buy, "10", Some("100"));
    // Empty symbols with manage_only_configured_symbols fails closed for opening orders.
    assert!(authorize_broker_order(&cfg, &buy, None, false, false, true).is_err());
    // Risk-reducing exit is allowed.
    assert!(authorize_broker_order(&cfg, &buy, None, false, true, true).is_ok());

    // Resolves max_daily_gross_notional_usd cap when max_order_notional_usd is None.
    cfg.symbols = vec!["AAPL".into()];
    cfg.risk_overrides.max_daily_gross_notional_usd = Some(500.0);
    assert!(authorize_broker_order(&cfg, &buy, None, false, false, true).is_err());

    // Unreadable strategy_file fails closed when max_order_notional_usd is None.
    cfg.risk_overrides.max_daily_gross_notional_usd = None;
    cfg.strategy_file = Some("/nonexistent/quant-vibe-missing-strategy.md".into());
    assert!(authorize_broker_order(&cfg, &buy, None, false, false, true).is_err());

    // authorize_protective_exit enforces env parity, non-opening intent, and positive qty.
    let mut stop_exit = eq_order("AAPL", OrderSide::Sell, "5", None);
    stop_exit.order_type = OrderType::Stop;
    stop_exit.stop_price = Some(fd("95"));
    assert!(authorize_protective_exit(false, false, &stop_exit, None).is_ok());
    assert!(authorize_protective_exit(true, true, &stop_exit, None).is_ok());
    assert!(authorize_protective_exit(true, false, &stop_exit, None).is_err());
    assert!(authorize_protective_exit(false, true, &stop_exit, None).is_err());

    let mut bad_intent = stop_exit.clone();
    bad_intent.position_intent = Some(PositionIntentKind::SellToOpen);
    assert!(authorize_protective_exit(false, false, &bad_intent, None).is_err());

    let mut zero_qty = stop_exit;
    zero_qty.quantity = FixedDecimal::ZERO;
    assert!(authorize_protective_exit(false, false, &zero_qty, None).is_err());
}

#[test]
fn dexter_bare_key_owner_case_normalization_spot_and_overflow() {
    let now = Utc.with_ymd_and_hms(2026, 6, 15, 15, 0, 0).unwrap();
    let exp = (now + ChronoDuration::hours(1)).to_rfc3339();
    let pack_nvda = GroundTruthPackProto {
        snapshot_id: "gt-nvda".into(),
        symbol: "NVDA".into(),
        as_of_utc: now.to_rfc3339(),
        snapshot_sha256: "a".into(),
        spot_price: None, // missing spot must NOT insert 0.0
        numeric_ground_truth: BTreeMap::from([("PE_Ratio".into(), 30.0)]),
        decision_card_json: String::new(),
        expires_at_utc: exp.clone(),
        hydrated_options: Vec::new(),
    };
    let pack_aapl = GroundTruthPackProto {
        snapshot_id: "gt-aapl".into(),
        symbol: "AAPL".into(),
        as_of_utc: now.to_rfc3339(),
        snapshot_sha256: "b".into(),
        spot_price: Some(DecimalValue::from_str_exact("200").unwrap()),
        numeric_ground_truth: BTreeMap::from([("only_aapl".into(), 12.0)]),
        decision_card_json: String::new(),
        expires_at_utc: exp.clone(),
        hydrated_options: Vec::new(),
    };
    let pack_nvda_dup = GroundTruthPackProto {
        numeric_ground_truth: BTreeMap::from([("PE_Ratio".into(), 99.0)]),
        ..pack_nvda.clone()
    };

    let tmap = build_ground_truth_map(&[pack_nvda.clone(), pack_nvda_dup, pack_aapl.clone()]);
    assert!(!tmap.contains_key("NVDA.spot_price"), "missing spot must not emit 0.0");
    assert_eq!(tmap.get("NVDA.pe_ratio"), Some(&30.0), "first pack must win via or_insert");

    // Bare key `only_aapl` belongs to AAPL, not packs[0] (NVDA).
    let cited = BTreeMap::from([("only_aapl".into(), 12.0)]);
    let rep_nvda = verify_execution_grounding(
        &cited,
        &[pack_nvda.clone(), pack_aapl.clone()],
        &["NVDA".into()],
        &[],
        now,
    );
    assert!(!rep_nvda.passed);
    let rep_aapl = verify_execution_grounding(
        &cited,
        &[pack_nvda.clone(), pack_aapl.clone()],
        &["AAPL".into()],
        &[],
        now,
    );
    assert!(rep_aapl.passed, "{rep_aapl:?}");

    // filter_cited_metrics retains mismatching value over passing duplicate-case key.
    let dup_cited = BTreeMap::from([
        ("AAPL.SPOT_PRICE".into(), 999.0),
        ("aapl.spot_price".into(), 200.0),
    ]);
    let filtered = filter_cited_metrics(&dup_cited, std::slice::from_ref(&pack_aapl));
    assert_eq!(filtered.get("AAPL.spot_price"), Some(&999.0));

    // Extreme values produce finite error > 1.0 (never Inf/NaN).
    let pack_extreme = GroundTruthPackProto {
        numeric_ground_truth: BTreeMap::from([("big".into(), -1e308), ("tiny".into(), 1e-11)]),
        ..pack_aapl.clone()
    };
    let ext_cited = BTreeMap::from([("AAPL.big".into(), 1e308), ("AAPL.tiny".into(), 1e308)]);
    let rep_ext = verify_execution_grounding(
        &ext_cited,
        std::slice::from_ref(&pack_extreme),
        &[],
        &[],
        now,
    );
    assert!(!rep_ext.passed);
    assert!(rep_ext.max_rel_error_pct.is_finite() && rep_ext.max_rel_error_pct > 1.0);
    for m in &rep_ext.mismatches {
        assert!(m.rel_error_pct.is_finite() && m.rel_error_pct > 1.0);
    }
}

#[test]
fn cycle_guards_timestamps_side_filter_qty_crossing_payoff_and_sleep() {
    let mut rt = AgentRuntimeState::default();
    // Long plan (older lexicographically due to Z vs -05:00? 12:00Z < 08:00-05:00 = 13:00Z!)
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: "e1".into(),
        client_order_id: "c1".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("110")),
        stop_loss_price: Some(fd("95")),
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: vec![],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: "2026-06-01T12:00:00Z".into(),
        updated_at_utc: "2026-06-01T12:00:00Z".into(),
    });
    // Newer long plan in -05:00 (13:00Z) with sub-min R:R (TP 104, SL 90 -> 0.4R)
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: "e2".into(),
        client_order_id: "c2".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Buy,
        qty: fd("10"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("104")),
        stop_loss_price: Some(fd("90")),
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: vec![],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: "2026-06-01T08:00:00-05:00".into(),
        updated_at_utc: "2026-06-01T08:00:00-05:00".into(),
    });
    // Even newer SHORT plan must be ignored for a LONG position!
    rt.record_pending_exit_plan(PendingExitPlan {
        entry_order_id: "e3".into(),
        client_order_id: "c3".into(),
        symbol: "AAPL".into(),
        asset_type: AssetType::Equity,
        side: OrderSide::Sell,
        qty: fd("10"),
        entry_price: Some(fd("100")),
        take_profit_price: Some(fd("80")),
        stop_loss_price: Some(fd("110")),
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: vec![],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: "2026-06-02T00:00:00Z".into(),
        updated_at_utc: "2026-06-02T00:00:00Z".into(),
    });
    let long_pos = pos("AAPL", AssetType::Equity, "10", "100", "101");

    // existing == None allows R:R improvement (0.4R -> 0.8R) when old_rr comes from active_plan (e2).
    let improve = OrderAdjustment {
        order_id: None,
        symbol: "AAPL".into(),
        new_limit_price: Some(fd("108")),
        new_stop_price: Some(fd("90")),
        new_stop_limit_price: None,
        new_quantity: None,
        rationale: "improve".into(),
    };
    assert!(
        validate_order_adjustment_risk_bounds("AAPL", &long_pos, &improve, None, &[], &rt, fd("1.5"))
            .is_ok()
    );

    // Non-positive qty / prices rejected; shrinking stop qty below min(prev, pos_abs) rejected.
    let stop = open_ord(
        ("sl-1", "exit_sl"),
        "AAPL",
        AssetType::Equity,
        OrderSide::Sell,
        OrderType::Stop,
        "10",
        (None, Some("90")),
    );
    let mut bad_qty = improve.clone();
    bad_qty.new_quantity = Some(FixedDecimal::ZERO);
    assert!(validate_order_adjustment_risk_bounds(
        "AAPL",
        &long_pos,
        &bad_qty,
        Some(&stop),
        std::slice::from_ref(&stop),
        &rt,
        fd("1.5")
    )
    .is_err());

    let shrink_stop = OrderAdjustment {
        order_id: Some("sl-1".into()),
        symbol: "AAPL".into(),
        new_limit_price: None,
        new_stop_price: Some(fd("92")),
        new_stop_limit_price: None,
        new_quantity: Some(fd("6")),
        rationale: "shrink".into(),
    };
    assert!(validate_order_adjustment_risk_bounds(
        "AAPL",
        &long_pos,
        &shrink_stop,
        Some(&stop),
        std::slice::from_ref(&stop),
        &rt,
        fd("1.5")
    )
    .is_err());
    // Allowed once position is reduced to 6 shares.
    let partial_pos = pos("AAPL", AssetType::Equity, "6", "100", "101");
    assert!(validate_order_adjustment_risk_bounds(
        "AAPL",
        &partial_pos,
        &shrink_stop,
        Some(&stop),
        std::slice::from_ref(&stop),
        &rt,
        fd("1.5")
    )
    .is_ok());

    let mut neg_px = improve;
    neg_px.new_stop_price = Some(fd("-1"));
    assert!(validate_order_adjustment_risk_bounds("AAPL", &long_pos, &neg_px, None, &[], &rt, fd("1.5")).is_err());

    // Market order (limit_price = None) crosses resting opposite exit, so not preserved.
    let mkt_buy = eq_order("AAPL", OrderSide::Buy, "5", None);
    assert!(!should_preserve_agent_open_order(
        &stop,
        &[&mkt_buy],
        fd("10"),
        &HashSet::from(["sl-1".into()]),
        &HashSet::new(),
        false
    ));
    // Non-closing Buy Stop on long/flat position is NOT treated as protective.
    let buy_stop = open_ord(
        ("bs-1", "entry_bs"),
        "AAPL",
        AssetType::Equity,
        OrderSide::Buy,
        OrderType::Stop,
        "5",
        (None, Some("105")),
    );
    let lim_buy = eq_order("AAPL", OrderSide::Buy, "5", Some("100"));
    assert!(!should_preserve_agent_open_order(
        &buy_stop,
        &[&lim_buy],
        fd("10"),
        &HashSet::new(),
        &HashSet::new(),
        false
    ));

    // Payoff guard rejects short invalidation_reason and omits bypass hint.
    let snap = AccountSnapshot {
        positions: vec![long_pos],
        ..Default::default()
    };
    let mut short_reason_sell = eq_order("AAPL", OrderSide::Sell, "10", Some("101"));
    short_reason_sell.invalidation_reason = Some("  ok  ".into());
    let err = validate_discretionary_close_payoff(
        &short_reason_sell,
        &snap,
        Some(fd("101")),
        std::slice::from_ref(&stop),
        &rt.pending_exit_plans,
        fd("0.50"),
        false,
        false,
    )
    .unwrap_err();
    assert!(err.contains("min_discretionary_close_rr"));
    assert!(!err.contains("invalidation_reason"));
    assert!(!err.contains("reduce_only=true"));

    // Sleep clamps to next_session_open_utc even when closed_interval_seconds == 0 (sleep <= base).
    let pre_minus_2m = Utc.with_ymd_and_hms(2026, 12, 14, 14, 28, 0).unwrap(); // Mon 09:28 EST
    assert_eq!(
        compute_session_aware_sleep_duration_at(900, 0, 0, ScheduleMode::Hours23_5, false, pre_minus_2m),
        Duration::from_secs(120)
    );
}

#[derive(Default)]
struct LoopbackState {
    gt_expired: bool,
    daily_stats_500: bool,
    open_orders: Vec<Value>,
    gw_wash_sales: Vec<Value>,
    account_delay_ms: u64,
    posted_orders: Vec<Value>,
    webhook_hits: usize,
}

async fn spawn_loopback(state: Arc<Mutex<LoopbackState>>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&state);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().map(str::to_string);
                        let is_paper_key = req
                            .headers()
                            .get("apca-api-key-id")
                            .and_then(|v| v.to_str().ok())
                            .is_some_and(|k| k.starts_with("PK"));
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let now = Utc::now();
                        let now_s = now.to_rfc3339();
                        let (delay, gt_exp, ds_500, open_orders, wash) = {
                            let g = st.lock().unwrap();
                            (
                                g.account_delay_ms,
                                g.gt_expired,
                                g.daily_stats_500,
                                g.open_orders.clone(),
                                g.gw_wash_sales.clone(),
                            )
                        };
                        if (path == "/v2/account" || path == "/v1/account") && delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                        let (status, body) = match (method.as_str(), path.as_str()) {
                            ("POST", "/webhook") => {
                                st.lock().unwrap().webhook_hits += 1;
                                (200, json!({"ok": true}))
                            }
                            ("GET", "/v2/account") => {
                                let acct_num = if is_paper_key { "PA100001" } else { "LA100001" };
                                (
                                    200,
                                    json!({
                                        "account_number": acct_num, "status": "ACTIVE", "currency": "USD",
                                        "shorting_enabled": true,
                                        "cash": "50000", "buying_power": "50000",
                                        "non_marginable_buying_power": "50000",
                                        "equity": "50000", "last_equity": "50000", "multiplier": "1"
                                    }),
                                )
                            }
                            ("GET", "/v1/account") => (
                                200,
                                json!({
                                    "plugin_id": "alpaca_paper", "environment": "paper",
                                    "account_id": "A-1", "account_label": "paper",
                                    "status": "ACTIVE", "currency": "USD",
                                    "cash": "50000", "buying_power": "50000",
                                    "equity": "50000", "last_equity": "50000"
                                }),
                            ),
                            ("GET", "/v2/positions") => (200, json!([])),
                            ("GET", "/v1/positions") => (200, json!({"positions": []})),
                            ("GET", "/v2/orders") => {
                                if ds_500 && query.as_deref().is_some_and(|q| q.contains("after=")) {
                                    (500, json!({"message": "db down"}))
                                } else {
                                    (200, Value::Array(open_orders))
                                }
                            }
                            ("GET", "/v1/orders") => (200, json!({"orders": open_orders})),
                            ("GET", "/v2/clock") => (
                                200,
                                json!({"timestamp": now_s, "is_open": true, "next_open": now_s, "next_close": now_s}),
                            ),
                            ("GET", "/v1/clock") => (
                                200,
                                json!({"timestamp": now_s, "is_open": true, "session_phase": "regular", "schedule_mode": "23_5"}),
                            ),
                            ("GET", "/v1/capabilities") => (200, json!({"supports_oco_orders": true})),
                            ("GET", p) if p.starts_with("/v2/assets/") => (
                                200,
                                json!({"symbol": p.trim_start_matches("/v2/assets/"), "status": "active", "tradable": true, "shortable": true, "easy_to_borrow": true}),
                            ),
                            ("GET", p) if p.starts_with("/v1/assets/") => (
                                200,
                                json!({"symbol": p.trim_start_matches("/v1/assets/"), "status": "active", "tradable": true, "shortable": true, "easy_to_borrow": true}),
                            ),
                            ("GET", "/v2/account/activities/FILL") => (200, json!([])),
                            ("GET", "/v1/fills") => (200, json!({"fills": []})),
                            ("GET", "/v1/wash-sales") => (200, json!({"cooldowns": wash})),
                            ("GET", p) if p.starts_with("/v1/quotes") => (
                                200,
                                json!({"quotes": []}),
                            ),
                            ("GET", p) if p.starts_with("/api/v1/platform/ground-truth/") => {
                                let exp = if gt_exp {
                                    (now - ChronoDuration::hours(1)).to_rfc3339()
                                } else {
                                    (now + ChronoDuration::hours(1)).to_rfc3339()
                                };
                                let sym = p.trim_start_matches("/api/v1/platform/ground-truth/");
                                (
                                    200,
                                    json!({
                                        "snapshot_id": "gt-1", "symbol": sym,
                                        "as_of_utc": now_s, "expires_at_utc": exp,
                                        "spot_price": {"units": 100, "nanos": 0}
                                    }),
                                )
                            }
                            ("GET", "/api/v1/platform/quotes") => {
                                if gt_exp {
                                    (404, json!({}))
                                } else {
                                    (
                                        200,
                                        json!({"quotes": [
                                            {"symbol": "AAPL", "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": now_s},
                                            {"symbol": "BRK.B", "price": 100.0, "bid": 99.95, "ask": 100.05, "as_of_utc": now_s}
                                        ]}),
                                    )
                                }
                            }
                            ("POST", "/v2/orders") => {
                                let v: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                                let side = v["side"].as_str().unwrap_or("buy").to_string();
                                let sym = v["symbol"].as_str().unwrap_or("AAPL").to_string();
                                st.lock().unwrap().posted_orders.push(v);
                                (
                                    200,
                                    json!({
                                        "id": "ord-1", "client_order_id": "cid-1",
                                        "symbol": sym, "asset_class": "us_equity",
                                        "side": side, "type": "limit", "qty": "5",
                                        "filled_qty": "0", "status": "new"
                                    }),
                                )
                            }
                            _ => (404, json!({})),
                        };
                        let bytes = serde_json::to_vec(&body).unwrap();
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(status).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(bytes)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), srv)
}

#[tokio::test]
async fn approvals_sha_ttl_408_pending_webhook_and_execution_guards() {
    // 1. Length-prefixed SHA prevents `|` delimiter collision.
    let mut o1 = eq_order("AAPL", OrderSide::Buy, "1", Some("100"));
    o1.client_order_id = "b|c".into();
    let mut o2 = eq_order("AAPL", OrderSide::Buy, "1", Some("100"));
    o2.client_order_id = "c".into();
    assert_ne!(
        compute_intent_sha256("a", ExecutionEnv::Paper, &o1),
        compute_intent_sha256("a|b", ExecutionEnv::Paper, &o2)
    );

    // 2. HTTP 408 is not a definitive rejection; 422 is.
    assert!(!is_definitive_broker_rejection(&BrokerError::HttpStatus {
        status: 408,
        body: "timeout".into(),
    }));
    assert!(is_definitive_broker_rejection(&BrokerError::HttpStatus {
        status: 422,
        body: "rejected".into(),
    }));

    let tmp = tempfile::tempdir().unwrap();
    let q_path = tmp.path().join("approvals.json");
    let queue = ApprovalQueue::new(&q_path);
    let now = Utc::now();

    // 3. Overflowing TTL fails closed without wrap.
    assert!(queue
        .enqueue("ag", ExecutionEnv::Paper, o1.clone(), fd("100"), fd("100"), vec![], "x".into(), u64::MAX, now)
        .is_err());

    // 4. pending_notional_totals_excluding includes in-flight Approved records.
    let rec_a = queue
        .enqueue_with_metadata(
            "ag",
            ExecutionEnv::Paper,
            o1.clone(),
            fd("100"),
            fd("500"),
            vec![],
            "x".into(),
            60,
            now,
            ApprovalMetadata {
                sector: Some("Tech".into()),
                industry: Some("Software".into()),
                mandate: None,
            },
        )
        .unwrap();
    let raw_q = std::fs::read_to_string(&q_path).unwrap().replace("\"PENDING\"", "\"APPROVED\"");
    assert!(raw_q.contains("\"APPROVED\""));
    std::fs::write(&q_path, raw_q).unwrap();
    let (by_sym, tot) = queue
        .pending_notional_totals_excluding("ag", ExecutionEnv::Paper, now + ChronoDuration::seconds(120), None)
        .unwrap();
    assert_eq!(tot, fd("500"));
    assert_eq!(by_sym.get("AAPL"), Some(&fd("500")));

    // 5. Webhook SSRF validation blocks private/link-local/metadata IPs & plaintext, allows loopback.
    let state = Arc::new(Mutex::new(LoopbackState::default()));
    let (base_url, srv) = spawn_loopback(Arc::clone(&state)).await;
    for bad in [
        "https://169.254.169.254/latest/meta-data",
        "https://10.0.0.1/hook",
        "https://192.168.1.5/hook",
        "https://172.16.0.1/hook",
        "https://100.64.0.1/hook",
        "https://[fc00::1]/hook",
        "https://[fe80::1]/hook",
        "https://[::ffff:169.254.169.254]/hook",
        "https://metadata.internal/hook",
        "http://example.com/hook",
        "https://example.com:0/hook",
    ] {
        assert!(
            notify_pending_approval_webhook(bad, &rec_a).await.is_err(),
            "expected webhook rejection for {bad}"
        );
    }
    notify_pending_approval_webhook(&format!("{base_url}/webhook"), &rec_a)
        .await
        .unwrap();
    assert_eq!(state.lock().unwrap().webhook_hits, 1);

    // 6. Tampering envelope fields (`sector`, `observed_spot_price`, `expires_at_utc`, `notional_usd`)
    //    is caught by Sha256Mismatch.
    let q2_path = tmp.path().join("approvals2.json");
    let q2 = ApprovalQueue::new(&q2_path);
    let rec_t = q2
        .enqueue_with_metadata(
            "ag",
            ExecutionEnv::Paper,
            o1.clone(),
            fd("100"),
            fd("100"),
            vec![],
            "x".into(),
            600,
            now,
            ApprovalMetadata {
                sector: Some("Tech".into()),
                industry: Some("Software".into()),
                mandate: None,
            },
        )
        .unwrap();
    let orig_json = std::fs::read_to_string(&q2_path).unwrap();
    let mut cfg = AgentConfig {
        agent_id: "ag".into(),
        template_slug: "system-value-core-quant".into(),
        execution_env: ExecutionEnv::Paper,
        alpaca_paper: true,
        api_base_url: base_url.clone(),
        mcp_base_url: base_url.clone(),
        upload_policy: UploadPolicy::LocalOnly,
        symbols: vec!["AAPL".into()],
        approval_queue_path: Some(q2_path.to_string_lossy().into()),
        velocity_ledger_path: Some(tmp.path().join("vel.json").to_string_lossy().into()),
        ..Default::default()
    };
    let client = QuantVibeClient::new_with_policy(
        base_url.clone(),
        Some("qv_test_token_12345".into()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();
    let broker_paper = AlpacaBroker::new_with_base_url(
        "PKTEST1234567890".into(),
        "SECRETTEST123456".into(),
        base_url.clone(),
        false,
    )
    .unwrap();
    let policy = RiskPolicy {
        require_bracket_on_entry: false,
        allow_short: true,
        max_single_position_pct: fd("0.50"),
        ..Default::default()
    };
    for (needle, repl) in [
        ("\"sector\": \"Tech\"", "\"sector\": \"Energy\""),
        ("\"observed_spot_price\": \"100\"", "\"observed_spot_price\": \"99\""),
        ("\"notional_usd\": \"100\"", "\"notional_usd\": \"1\""),
    ] {
        std::fs::write(&q2_path, orig_json.replace(needle, repl)).unwrap();
        let err = q2
            .approve_and_execute(&rec_t.intent_id, &rec_t.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
            .await
            .unwrap_err();
        assert!(matches!(err, ApprovalError::Sha256Mismatch(_)), "tamper {needle}: {err:?}");
    }
    std::fs::write(&q2_path, &orig_json).unwrap();

    // 7. Expired GT pack spot fallback fails closed with MissingLiveSpot.
    state.lock().unwrap().gt_expired = true;
    let err_gt = q2
        .approve_and_execute(&rec_t.intent_id, &rec_t.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
        .await
        .unwrap_err();
    assert!(matches!(err_gt, ApprovalError::MissingLiveSpot(_)), "{err_gt:?}");
    state.lock().unwrap().gt_expired = false;

    // 8. manage_only_configured_symbols=true with empty symbols fails closed.
    cfg.manage_only_configured_symbols = true;
    cfg.symbols.clear();
    let err_empty = q2
        .approve_and_execute(&rec_t.intent_id, &rec_t.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
        .await
        .unwrap_err();
    assert!(
        matches!(err_empty, ApprovalError::StageARejected { ref code, .. } if code == "SYMBOL_NOT_MANAGED"),
        "{err_empty:?}"
    );
    cfg.manage_only_configured_symbols = false;
    cfg.symbols = vec!["AAPL".into(), "BRK.B".into()];

    // 9. Cedar guard invoked in approve_and_execute blocks order exceeding max_daily_gross_notional_usd
    //    even when RiskPolicy omits max_order_notional_usd.
    cfg.risk_overrides.max_daily_gross_notional_usd = Some(50.0);
    let err_cedar = q2
        .approve_and_execute(&rec_t.intent_id, &rec_t.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
        .await
        .unwrap_err();
    assert!(
        matches!(err_cedar, ApprovalError::StageARejected { ref code, .. } if code == "OMNI_POLICY_CEDAR_DENIED"),
        "{err_cedar:?}"
    );
    cfg.risk_overrides.max_daily_gross_notional_usd = None;

    // 10. Cross-process .exec.lock is held while approve_and_execute runs; AND TTL expiry during
    //     slow preflight is caught by claim_pending.
    let q_exp_path = tmp.path().join("approvals_exp.json");
    let q_exp = ApprovalQueue::new(&q_exp_path);
    let expiry_start = Utc::now();
    let rec_exp = q_exp
        .enqueue("ag", ExecutionEnv::Paper, o1.clone(), fd("100"), fd("100"), vec![], "x".into(), 1, expiry_start)
        .unwrap();
    // Pre-lock the sibling `.exec.lock` to verify approve_and_execute respects it across handles.
    let exec_lock_path = tmp.path().join("approvals_exp.json.exec.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&exec_lock_path)
        .unwrap();
    lock_file.try_lock().unwrap();
    state.lock().unwrap().account_delay_ms = 250;
    let mut cfg_exp = cfg.clone();
    cfg_exp.approval_queue_path = Some(q_exp_path.to_string_lossy().into());
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        drop(lock_file);
    });
    let t0 = std::time::Instant::now();
    // Start 100ms before expiry; 120ms lock wait + 250ms account delay exceeds TTL -> Expired!
    let err_exp = q_exp
        .approve_and_execute(
            &rec_exp.intent_id,
            &rec_exp.intent_sha256,
            false,
            &cfg_exp,
            &client,
            &broker_paper,
            &policy,
            expiry_start + ChronoDuration::milliseconds(900),
        )
        .await
        .unwrap_err();
    releaser.await.unwrap();
    assert!(t0.elapsed() >= Duration::from_millis(110));
    assert!(matches!(err_exp, ApprovalError::Expired(_)), "{err_exp:?}");
    state.lock().unwrap().account_delay_ms = 0;

    // 11. Opening short approval records PendingExitPlan with side=Sell.
    let mut short_ord = eq_order("AAPL", OrderSide::Sell, "5", Some("100"));
    short_ord.position_intent = Some(PositionIntentKind::SellToOpen);
    short_ord.take_profit_price = Some(fd("85"));
    short_ord.stop_loss_price = Some(fd("108"));
    let rec_s = q2
        .enqueue("ag", ExecutionEnv::Paper, short_ord, fd("100"), fd("500"), vec![], "short".into(), 600, now)
        .unwrap();
    let (done_s, _) = q2
        .approve_and_execute(&rec_s.intent_id, &rec_s.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
        .await
        .unwrap();
    assert_eq!(done_s.status, PendingApprovalStatus::Submitted);
    let rt_after = RuntimeStateStore::from_config(&cfg).load().unwrap();
    let plan = rt_after.pending_exit_plans.get("ord-1").expect("short exit plan persisted");
    assert_eq!(plan.side, OrderSide::Sell);
    assert_eq!(plan.take_profit_price, Some(fd("85")));
    assert_eq!(plan.stop_loss_price, Some(fd("108")));

    // 12. Live broker fails closed on get_daily_order_stats HTTP 500.
    state.lock().unwrap().daily_stats_500 = true;
    let q_live_path = tmp.path().join("approvals_live.json");
    let q_live = ApprovalQueue::new(&q_live_path);
    let rec_l = q_live
        .enqueue("ag", ExecutionEnv::Live, o1.clone(), fd("100"), fd("100"), vec![], "live".into(), 600, now)
        .unwrap();
    let mut cfg_live = cfg.clone();
    cfg_live.execution_env = ExecutionEnv::Live;
    cfg_live.alpaca_paper = false;
    cfg_live.confirm_live_trading = true;
    cfg_live.approval_queue_path = Some(q_live_path.to_string_lossy().into());
    let broker_live = AlpacaBroker::new_with_base_url(
        "AKTEST1234567890".into(),
        "SECRETTEST123456".into(),
        base_url.clone(),
        true,
    )
    .unwrap();
    let err_ds = q_live
        .approve_and_execute(&rec_l.intent_id, &rec_l.intent_sha256, true, &cfg_live, &client, &broker_live, &policy, Utc::now())
        .await
        .unwrap_err();
    assert!(
        matches!(err_ds, ApprovalError::StageARejected { ref code, .. } if code == "DAILY_ORDER_STATS_UNAVAILABLE"),
        "{err_ds:?}"
    );
    state.lock().unwrap().daily_stats_500 = false;

    // 13. Existing agent-owned open buy order remains counted during approve_and_execute
    //     because approvals never cancel resting orders (`agent_order_prefix: None`).
    let agent_prefix = quant_agent::engine::agent_order_id_prefix(&cfg.agent_id);
    state.lock().unwrap().open_orders = vec![json!({
        "id": "open-ag-1",
        "client_order_id": format!("{agent_prefix}existing-buy"),
        "symbol": "AAPL",
        "asset_class": "us_equity",
        "side": "buy",
        "type": "limit",
        "qty": "249",
        "filled_qty": "0",
        "limit_price": "100",
        "status": "new"
    })];
    let buy_2 = eq_order("AAPL", OrderSide::Buy, "2", Some("100")); // 249 + 2 = 251 * 100 = 25100 > 50% of 50000
    let rec_cap = q2
        .enqueue("ag", ExecutionEnv::Paper, buy_2, fd("100"), fd("200"), vec![], "cap".into(), 600, now)
        .unwrap();
    let err_cap = q2
        .approve_and_execute(&rec_cap.intent_id, &rec_cap.intent_sha256, false, &cfg, &client, &broker_paper, &policy, Utc::now())
        .await
        .unwrap_err();
    assert!(
        matches!(err_cap, ApprovalError::StageARejected { .. }),
        "expected Stage A rejection counting existing agent-owned open order, got {err_cap:?}"
    );

    // 14. TradeGateway wash-sale endpoint merges cleanly without error (dedup logic unit-tested in approvals).
    state.lock().unwrap().open_orders.clear();
    let older_dt: DateTime<Utc> = now - ChronoDuration::days(20);
    let newer_dt: DateTime<Utc> = now - ChronoDuration::days(2);
    state.lock().unwrap().gw_wash_sales = vec![
        json!({
            "symbol": "BRK-B", "underlying": "BRK-B",
            "is_call_option": false, "is_put_option": false,
            "last_loss_date_utc": older_dt.to_rfc3339(),
            "loss_date_et": older_dt.format("%Y-%m-%d").to_string(),
            "safe_reentry_date": (older_dt + ChronoDuration::days(31)).format("%Y-%m-%d").to_string(),
            "realized_loss": "-10"
        }),
        json!({
            "symbol": "BRK.B", "underlying": "BRK.B",
            "is_call_option": false, "is_put_option": false,
            "last_loss_date_utc": newer_dt.to_rfc3339(),
            "loss_date_et": newer_dt.format("%Y-%m-%d").to_string(),
            "safe_reentry_date": (newer_dt + ChronoDuration::days(31)).format("%Y-%m-%d").to_string(),
            "realized_loss": "-25"
        }),
    ];
    let gw_broker = TradeGatewayBroker::new(
        base_url.clone(),
        Some("tok".into()),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    let brk_buy = eq_order("BRK.B", OrderSide::Buy, "1", Some("100"));
    let rec_ws = q2
        .enqueue("ag", ExecutionEnv::Paper, brk_buy, fd("100"), fd("100"), vec![], "ws".into(), 600, now)
        .unwrap();
    let mut ws_policy = policy.clone();
    ws_policy.wash_sale_policy = quant_agent::wash_sale::WashSalePolicy::Warn;
    // Gateway /v1/orders POST isn't registered -> returns broker HTTP 404 only AFTER wash-sale dedup & Stage A pass.
    let res_ws = q2
        .approve_and_execute(&rec_ws.intent_id, &rec_ws.intent_sha256, false, &cfg, &client, &gw_broker, &ws_policy, Utc::now())
        .await;
    assert!(!matches!(res_ws, Err(ApprovalError::StageARejected { .. })), "{res_ws:?}");

    srv.abort();
}

struct ScriptedCycleAdapter {
    decision: quant_agent::adapters::AdapterDecision,
}

#[async_trait::async_trait]
impl quant_agent::adapters::DecisionAdapter for ScriptedCycleAdapter {
    async fn decide(
        &self,
        _ctx: &quant_agent::adapters::CycleContext,
    ) -> Result<quant_agent::adapters::AdapterDecision, quant_agent::adapters::AdapterError> {
        Ok(self.decision.clone())
    }
    fn name(&self) -> &'static str {
        "scripted-audit-e2e"
    }
}

#[tokio::test]
async fn full_e2e_cycle_mandate_dexter_stage_b_approval_cedar_instant_fill_and_exit_arming() {
    use quant_agent::adapters::AdapterDecision;
    use quant_agent::broker::OrderSubmission;
    use quant_agent::engine::{run_once_cycle, CycleOptions};
    use quant_agent::wire::AutoTradeRunAnalysisProto;

    #[derive(Default)]
    struct E2eState {
        posted_orders: Vec<Value>,
        open_orders: Vec<Value>,
        positions: Vec<Value>,
    }
    let st = Arc::new(Mutex::new(E2eState::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let st_srv = Arc::clone(&st);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&st_srv);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let st = Arc::clone(&st);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let raw = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default();
                        let now = Utc::now();
                        let now_s = now.to_rfc3339();
                        let exp_s = (now + ChronoDuration::hours(1)).to_rfc3339();
                        let (status, body) = match (method.as_str(), path.as_str()) {
                            ("GET", "/v2/account") => (
                                200,
                                json!({
                                    "account_number": "PA-E2E", "status": "ACTIVE", "currency": "USD",
                                    "cash": "100000", "buying_power": "100000",
                                    "non_marginable_buying_power": "100000",
                                    "equity": "100000", "last_equity": "100000", "multiplier": "1"
                                }),
                            ),
                            ("GET", "/v2/positions") => (
                                200,
                                Value::Array(st.lock().unwrap().positions.clone()),
                            ),
                            ("GET", "/v2/orders") => (
                                200,
                                Value::Array(st.lock().unwrap().open_orders.clone()),
                            ),
                            ("GET", "/v2/clock") => (
                                200,
                                json!({"timestamp": now_s, "is_open": true, "next_open": now_s, "next_close": exp_s}),
                            ),
                            ("GET", "/v2/assets/MSFT") => (
                                200,
                                json!({"symbol": "MSFT", "class": "us_equity", "status": "active", "tradable": true, "marginable": true, "shortable": true, "easy_to_borrow": true, "fractionable": true}),
                            ),
                            ("GET", "/v2/stocks/MSFT/quotes/latest") => (
                                200,
                                json!({"quote": {"bp": 199.95, "ap": 200.05, "t": now_s}}),
                            ),
                            ("GET", "/v2/account/activities/FILL") => (200, json!([])),
                            ("GET", "/api/v1/platform/quotes") => (
                                200,
                                json!({"quotes": [{"symbol": "MSFT", "price": 200.0, "bid": 199.95, "ask": 200.05, "as_of_utc": now_s}]}),
                            ),
                            ("GET", "/api/v1/platform/ground-truth/MSFT") => (
                                200,
                                json!({
                                    "snapshot_id": "gt-msft-e2e", "symbol": "MSFT",
                                    "as_of_utc": now_s, "expires_at_utc": exp_s,
                                    "spot_price": {"units": 200, "nanos": 0},
                                    "numeric_ground_truth": {"roic_5y_median": 28.0}
                                }),
                            ),
                            ("GET", "/api/v1/desk/cards/MSFT") => (
                                200,
                                json!({
                                    "symbol": "MSFT", "model": "VOS-1", "verdict": "BUY",
                                    "margin_of_safety_pct": 22.0, "sector": "Technology",
                                    "industry": "Software", "as_of_utc": now_s
                                }),
                            ),
                            ("POST", "/v2/orders") => {
                                let v: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                                let mut g = st.lock().unwrap();
                                g.posted_orders.push(v.clone());
                                let is_exit = v["side"].as_str() == Some("sell");
                                if !is_exit {
                                    // Entry order fills immediately; update position so ExitOrderManager arms OCO!
                                    g.positions = vec![json!({
                                        "symbol": "MSFT", "asset_class": "us_equity",
                                        "qty": "20", "avg_entry_price": "200.00",
                                        "current_price": "200.00", "market_value": "4000.00",
                                        "unrealized_pl": "0.00"
                                    })];
                                    (
                                        200,
                                        json!({
                                            "id": "entry-msft-1",
                                            "client_order_id": v["client_order_id"].as_str().unwrap_or("cid-entry"),
                                            "symbol": "MSFT", "asset_class": "us_equity",
                                            "side": "buy", "type": "limit", "qty": "20",
                                            "filled_qty": "20", "filled_avg_price": "200.00",
                                            "status": "filled", "filled_at": now_s
                                        }),
                                    )
                                } else {
                                    // Protective OCO exit order placed by ExitOrderManager::on_entry_fill!
                                    let exit_id = format!("exit-msft-{}", g.posted_orders.len());
                                    g.open_orders.push(json!({
                                        "id": exit_id,
                                        "client_order_id": v["client_order_id"].as_str().unwrap_or("exit_ag_1"),
                                        "symbol": "MSFT", "asset_class": "us_equity",
                                        "side": "sell", "type": "limit",
                                        "order_class": v["order_class"].as_str().unwrap_or("oco"),
                                        "qty": "20", "filled_qty": "0",
                                        "limit_price": "240.00", "status": "new"
                                    }));
                                    (
                                        200,
                                        json!({
                                            "id": exit_id,
                                            "client_order_id": v["client_order_id"].as_str().unwrap_or("exit_ag_1"),
                                            "symbol": "MSFT", "asset_class": "us_equity",
                                            "side": "sell", "type": "limit",
                                            "order_class": v["order_class"].as_str().unwrap_or("oco"),
                                            "qty": "20", "filled_qty": "0",
                                            "limit_price": "240.00", "status": "new"
                                        }),
                                    )
                                }
                            }
                            _ => (404, json!({})),
                        };
                        let bytes = serde_json::to_vec(&body).unwrap();
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(StatusCode::from_u16(status).unwrap())
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(bytes)))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
            });
        }
    });
    let base_url = format!("http://127.0.0.1:{}", addr.port());
    let tmp = tempfile::tempdir().unwrap();
    let appr_path = tmp.path().join("approvals.json");
    let vel_path = tmp.path().join("velocity.json");

    let mut cfg = AgentConfig {
        agent_id: "ag-e2e-full".into(),
        template_slug: "system-long-term-player".into(),
        execution_env: ExecutionEnv::Paper,
        alpaca_paper: true,
        api_base_url: base_url.clone(),
        mcp_base_url: base_url.clone(),
        upload_policy: UploadPolicy::LocalOnly,
        symbols: vec!["MSFT".into()],
        manage_only_configured_symbols: true,
        push_telemetry: false,
        commit_intents: false,
        approval_queue_path: Some(appr_path.to_string_lossy().into()),
        velocity_ledger_path: Some(vel_path.to_string_lossy().into()),
        permission_policy: Some(PermissionPolicyConfig {
            default_action: Some(PermissionAction::AlwaysAllow),
            rules: vec![PermissionRule {
                id: "review-over-2500".into(),
                action: PermissionAction::HumanReview,
                notional_gt_usd: Some(fd("2500")),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    cfg.risk_overrides.require_bracket_on_entry = Some(false);
    cfg.risk_overrides.auto_place_exit_orders = Some(true);
    cfg.risk_overrides.max_order_notional_usd = Some(10_000.0);

    let client = QuantVibeClient::new_with_policy(
        base_url.clone(),
        Some("qv_e2e_token_12345".into()),
        UploadPolicy::LocalOnly,
        &[],
    )
    .unwrap();
    let broker = AlpacaBroker::new_with_base_url(
        "PKE2E1234567890".into(),
        "SECRETE2E123456".into(),
        base_url.clone(),
        false,
    )
    .unwrap();

    // Simple entry with explicit TP + SL (non-native bracket) so instant fill triggers ExitOrderManager OCO arming!
    let mut buy = eq_order("MSFT", OrderSide::Buy, "20", Some("200")); // $4,000 > $2,500 -> HUMAN_REVIEW
    buy.order_class = Some(OrderClass::Simple);
    buy.take_profit_price = Some(fd("240"));
    buy.stop_loss_price = Some(fd("180"));
    buy.stop_loss_limit_price = Some(fd("179"));
    let adapter = ScriptedCycleAdapter {
        decision: AdapterDecision {
            orders: vec![buy],
            order_adjustments: Vec::new(),
            run_analysis: AutoTradeRunAnalysisProto::default(),
            cited_metrics: BTreeMap::from([
                ("MSFT.spot_price".into(), 200.0),
                ("MSFT.roic_5y_median".into(), 28.0),
            ]),
            ground_truth_snapshot_id: "gt-msft-e2e".into(),
            tool_calls_count: 0,
            tool_names: Vec::new(),
            web_searches_count: 0,
            task_id: None,
            trajectory: Vec::new(),
        },
    };

    // Step 1: Full run_once_cycle -> passes LongTerm mandate (fresh VOS-1 card + 22% MOS) + Dexter -> queued in Stage B!
    let summary = run_once_cycle(
        &cfg,
        &client,
        &broker,
        &adapter,
        CycleOptions {
            dry_run: false,
            no_telemetry: true,
            allow_live: false,
            now_override: None,
        },
    )
    .await
    .unwrap();
    assert!(summary.dexter_report.passed, "{:?}", summary.dexter_report);
    assert!(summary.orders_rejected.is_empty(), "{:?}", summary.orders_rejected);
    assert_eq!(summary.orders_pending_approval.len(), 1);
    assert!(st.lock().unwrap().posted_orders.is_empty(), "must not post before human approval");

    // Step 2: Approve & execute -> Cedar + Stage A + Mandate + instant fill -> ExitOrderManager arms resting OCO!
    let pending = &summary.orders_pending_approval[0];
    assert_eq!(pending.mandate, Some(Mandate::LongTerm));
    let queue = ApprovalQueue::new(&appr_path);
    let risk_policy = quant_agent::engine::resolve_approval_risk_policy(&cfg, &client, &broker)
        .await
        .unwrap();
    let (done, sub) = queue
        .approve_and_execute(
            &pending.intent_id,
            &pending.intent_sha256,
            false,
            &cfg,
            &client,
            &broker,
            &risk_policy,
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(done.status, PendingApprovalStatus::Submitted);
    assert!(matches!(sub, OrderSubmission::Filled(_)));

    // Verify 2 broker POSTs: (1) MSFT entry buy, (2) protective OCO exit sell armed by ExitOrderManager!
    let posted = st.lock().unwrap().posted_orders.clone();
    assert_eq!(posted.len(), 2, "expected entry + OCO protective exit POSTs, got {posted:?}");
    assert_eq!(posted[0]["side"], "buy");
    assert_eq!(posted[1]["side"], "sell");
    assert_eq!(posted[1]["order_class"], "oco");

    // Step 3: Verify persisted RuntimeStateStore has PendingExitPlan marked ExitOrderPlaced on reload!
    let reloaded = RuntimeStateStore::from_config(&cfg).load().unwrap();
    let plan = reloaded
        .pending_exit_plans
        .get("entry-msft-1")
        .expect("exit plan persisted across reload");
    assert_eq!(plan.status, PendingExitPlanStatus::ExitOrderPlaced);
    assert!(!plan.exit_order_ids.is_empty());

    // Step 4: Replay approval is rejected fail-closed!
    let replay = queue
        .approve_and_execute(
            &pending.intent_id,
            &pending.intent_sha256,
            false,
            &cfg,
            &client,
            &broker,
            &risk_policy,
            Utc::now(),
        )
        .await;
    assert!(matches!(replay, Err(ApprovalError::NotPending { .. })));

    srv.abort();
}
