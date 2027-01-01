use super::*;
use crate::price_review::Events;
use crate::review_log::Wake;
use std::net::{Ipv4Addr, TcpListener};
use std::process::Stdio;
use tokio::process::Command;

const REGULAR: &str = "2026-12-28T15:30:00Z";

async fn start_gateway(
    option_entries: bool,
) -> (
    tempfile::TempDir,
    tokio::process::Child,
    TradeGatewayBroker,
    AgentConfig,
    TcpListener,
    AccountSnapshot,
) {
    let binary = std::env::var_os("QUANTVIBE_TRADE_GATEWAY_BIN")
        .expect("set QUANTVIBE_TRADE_GATEWAY_BIN to the compiled paper gateway");
    let dir = tempfile::tempdir().unwrap();
    // The model and platform have no responder. Even a swallowed connection
    // attempt leaves a queued socket, which is checked after the cycle.
    let outbound = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    outbound.set_nonblocking(true).unwrap();
    let offline = format!("http://{}", outbound.local_addr().unwrap());
    let address = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap();
    let gateway = format!("http://{address}");
    let token = Uuid::new_v4().to_string();
    let mut command = Command::new(binary);
    command.env_clear();
    if option_entries {
        command
            .env("QUANT_GATEWAY_ALLOW_OPTIONS", "true")
            .env("QUANT_GATEWAY_REQUIRE_BRACKET_ON_ENTRY", "false");
    }
    let mut process = command
        .env("HOME", dir.path())
        .env("TRADE_GATEWAY_AUTH_TOKEN", &token)
        .env("QUANT_GATEWAY_PAPERSIM_CLOCK_UTC", REGULAR)
        .args([
            "serve",
            "--bind",
            &address.to_string(),
            "--environment",
            "paper",
        ])
        .args(["--default-plugin", "papersim", "--vault-dir"])
        .arg(dir.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start isolated paper gateway");
    let broker = TradeGatewayBroker::new(
        gateway.clone(),
        Some(token),
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap()
    .with_retry_config(0, 1);
    let before = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                process.try_wait().unwrap().is_none(),
                "paper gateway exited"
            );
            if let Ok(account) = broker.get_account_snapshot().await {
                break account;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("paper gateway did not serve an account");
    assert!(before.equity_nav.is_positive());
    assert!(broker.get_market_clock().await.unwrap().is_open);
    assert!(broker.list_open_orders().await.unwrap().is_empty());
    let cfg = AgentConfig {
        agent_id: "ag-maintenance".into(),
        execution_env: ExecutionEnv::Paper,
        broker: Some(BrokerKind::TradeGateway),
        trade_gateway_url: Some(gateway),
        api_base_url: offline.clone(),
        mcp_base_url: offline.clone(),
        openai_base_url: offline,
        symbols: vec!["SPY".into()],
        news_review_poll_seconds: 60,
        push_telemetry: false,
        commit_intents: false,
        velocity_ledger_path: Some(dir.path().join("ledger.json").to_string_lossy().into()),
        approval_queue_path: Some(dir.path().join("approvals.json").to_string_lossy().into()),
        ..AgentConfig::default()
    };
    (dir, process, broker, cfg, outbound, before)
}

#[tokio::test]
async fn quota_maintenance_syncs_paper_account_without_model_or_orders() {
    let (_dir, mut process, broker, cfg, outbound, before) = start_gateway(false).await;
    let state = RuntimeStateStore::from_config(&cfg);
    state
        .save(&AgentRuntimeState {
            consecutive_grounding_failures: 2,
            ..Default::default()
        })
        .unwrap();
    let client = QuantVibeClient::from_config(&cfg, None).unwrap();
    let adapter = OpenAiCompatibleAdapter::new(
        &cfg.openai_base_url,
        &cfg.openai_model,
        Uuid::new_v4().to_string(),
    )
    .unwrap()
    .with_timeout(Duration::from_millis(250));
    let summary = tokio::time::timeout(
        Duration::from_secs(15),
        run_cycle_with_events(
            &cfg,
            &client,
            &broker,
            &adapter,
            CycleOptions {
                dry_run: false,
                no_telemetry: true,
                allow_live: false,
                now_override: Some(REGULAR.parse().unwrap()),
            },
            Events {
                wake: Wake::Maintenance,
                ..Events::default()
            },
        ),
    )
    .await
    .expect("maintenance stalled")
    .unwrap();

    assert_eq!(summary.adapter, "maintenance");
    assert_eq!(summary.orders_proposed, 0);
    assert_eq!(summary.orders_approved, 0);
    assert_eq!(summary.orders_adjusted, 0);
    assert!(summary.orders_pending_approval.is_empty());
    assert!(summary.fills_executed.is_empty());
    assert!(summary.intent_commit_ids.is_empty());
    assert!(!summary.telemetry_pushed);
    assert!(summary.news_scope.is_some());
    assert_eq!(summary.post_trade_snapshot.equity_nav, before.equity_nav);
    let saved = state.load().unwrap();
    assert_eq!(saved.consecutive_grounding_failures, 2);
    assert_eq!(
        saved.funding_ledger.last_equity_nanos,
        Some(before.equity_nav.scaled_nanos())
    );
    let history = UiHistoryStore::from_config(&cfg).load();
    assert_eq!(history.recent_runs[0].run_id, summary.run_id);
    assert_eq!(history.recent_runs[0].adapter, "maintenance");
    assert!(broker.list_open_orders().await.unwrap().is_empty());
    assert!(broker.list_recent_fills(None).await.unwrap().is_empty());
    assert_eq!(
        outbound.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    process.kill().await.unwrap();
}

fn price(raw: &str) -> FixedDecimal {
    FixedDecimal::from_str_exact(raw).unwrap()
}

/// Use the actual fill and the gateway's newly armed order as the durable
/// references. Distinct take-profit prices identify the two lots independently.
async fn enter_lot(
    broker: &TradeGatewayBroker,
    cfg: &AgentConfig,
    lot: &str,
    target: FixedDecimal,
) -> PendingExitPlan {
    let order = OrderIntent {
        client_order_id: format!("{}{lot}", agent_order_id_prefix(&cfg.agent_id)),
        symbol: "AAPL270115C00200000".into(),
        asset_type: AssetType::Option,
        side: OrderSide::Buy,
        order_type: OrderType::Limit,
        quantity: FixedDecimal::ONE,
        limit_price: Some(price("4.00")),
        stop_price: None,
        option_type: Some("CALL".into()),
        strike: Some(price("200")),
        expiration: Some("2027-01-15".into()),
        position_intent: Some(crate::risk::PositionIntentKind::BuyToOpen),
        extended_hours: false,
        time_in_force: Some("day".into()),
        order_class: Some(OrderClass::Simple),
        take_profit_price: Some(target),
        stop_loss_price: None,
        stop_loss_limit_price: None,
        invalidation_reason: None,
        reduce_only: false,
        rationale: "Verify paper exit ownership".into(),
    };
    let OrderSubmission::Filled(fill) = broker
        .submit_order(&order, order.limit_price)
        .await
        .unwrap()
    else {
        panic!("expected a paper fill for {lot}");
    };
    let (status, side) = broker
        .lookup_submission(&order.client_order_id)
        .await
        .unwrap();
    assert_eq!(side, order.side);
    assert_eq!(status.broker_order_ref, fill.broker_order_ref);
    assert_eq!(status.client_order_id, order.client_order_id);
    let exit = broker
        .list_open_orders()
        .await
        .unwrap()
        .into_iter()
        .find(|open| {
            open.symbol == order.symbol
                && open.side == OrderSide::Sell
                && open.limit_price == Some(target)
        })
        .expect("gateway must arm a distinct protective exit");
    assert!(exit.client_order_id.starts_with("exit_tp_"));
    assert_eq!(exit.remaining_quantity, fill.quantity);
    PendingExitPlan {
        entry_order_id: fill.broker_order_ref,
        client_order_id: status.client_order_id,
        symbol: fill.symbol,
        asset_type: fill.asset_type,
        side: fill.side,
        qty: fill.quantity,
        entry_price: Some(fill.fill_price),
        take_profit_price: exit.limit_price,
        stop_loss_price: None,
        stop_loss_limit_price: None,
        bracket_attached_natively: false,
        exit_order_ids: vec![exit.broker_order_ref],
        status: PendingExitPlanStatus::ExitOrderPlaced,
        created_at_utc: fill.executed_at_utc.clone(),
        updated_at_utc: fill.executed_at_utc,
    }
}

async fn adjust_lot(
    broker: &TradeGatewayBroker,
    cfg: &AgentConfig,
    plan: &PendingExitPlan,
    state: &mut AgentRuntimeState,
) -> usize {
    let account = broker.get_account_snapshot().await.unwrap();
    let open = broker.list_open_orders().await.unwrap();
    let caps = broker.fetch_active_capabilities().await;
    execute_order_adjustments_with_policy(
        cfg,
        broker,
        &caps,
        false,
        FixedDecimal::ONE,
        &account,
        &open,
        None,
        &BTreeSet::new(),
        None,
        "paper-exit-ownership",
        &[OrderAdjustment {
            order_id: Some(plan.exit_order_ids[0].clone()),
            symbol: plan.symbol.clone(),
            new_limit_price: Some(price("7.25")),
            new_stop_price: None,
            new_stop_limit_price: None,
            new_quantity: None,
            rationale: "Raise one linked profit target".into(),
        }],
        state,
    )
    .await
}

#[tokio::test]
async fn gateway_adjustment_requires_own_entry_and_preserves_other_lot_on_reload() {
    let (_dir, mut process, broker, cfg, _outbound, _) = start_gateway(true).await;
    let first = enter_lot(&broker, &cfg, "first", price("6.50")).await;
    let second = enter_lot(&broker, &cfg, "second", price("8.50")).await;
    assert_ne!(first.entry_order_id, second.entry_order_id);
    assert_ne!(first.exit_order_ids, second.exit_order_ids);
    let before = broker.list_open_orders().await.unwrap();
    assert_eq!(before.len(), 2);
    let unchanged = |orders: &[OpenOrder], plan: &PendingExitPlan| {
        assert!(orders
            .iter()
            .any(|open| open.broker_order_ref == plan.exit_order_ids[0]
                && open.limit_price == plan.take_profit_price
                && open.remaining_quantity == plan.qty));
    };
    let store = RuntimeStateStore::from_config(&cfg);
    let mut state = AgentRuntimeState::default();
    state.record_pending_exit_plan(first.clone());
    // A matching symbol does not make the second exit part of the first entry.
    assert_eq!(adjust_lot(&broker, &cfg, &second, &mut state).await, 0);
    unchanged(&broker.list_open_orders().await.unwrap(), &second);
    state.record_pending_exit_plan(second.clone());
    store.save(&state).unwrap();
    let mut observed = store.load().unwrap();
    let mut other = cfg.clone();
    other.agent_id = "ag-other".into();
    assert_eq!(adjust_lot(&broker, &other, &first, &mut observed).await, 0);
    let orders = broker.list_open_orders().await.unwrap();
    unchanged(&orders, &first);
    unchanged(&orders, &second);
    assert_eq!(observed.pending_exit_plans, state.pending_exit_plans);

    // A stale journal can assign the same order to two different entries.
    let mut ambiguous = store.load().unwrap();
    ambiguous
        .pending_exit_plans
        .get_mut(&second.entry_order_id)
        .unwrap()
        .exit_order_ids
        .push(first.exit_order_ids[0].clone());
    store.save(&ambiguous).unwrap();
    let mut restored = store.load().unwrap();
    assert_eq!(adjust_lot(&broker, &cfg, &first, &mut restored).await, 0);
    assert_eq!(restored.pending_exit_plans, ambiguous.pending_exit_plans);
    assert_eq!(
        store.load().unwrap().pending_exit_plans,
        ambiguous.pending_exit_plans
    );
    let orders = broker.list_open_orders().await.unwrap();
    unchanged(&orders, &first);
    unchanged(&orders, &second);
    store.save(&state).unwrap();
    let mut owned = store.load().unwrap();
    assert_eq!(adjust_lot(&broker, &cfg, &first, &mut owned).await, 1);
    let immediate = store.load().unwrap();
    assert_eq!(
        immediate.pending_exit_plans[&first.entry_order_id].exit_order_ids,
        owned.pending_exit_plans[&first.entry_order_id].exit_order_ids
    );
    assert_eq!(immediate.pending_exit_plans[&second.entry_order_id], second);
    write_runtime_state(&store, &owned, &BTreeSet::new(), &BTreeSet::new()).unwrap();
    let reloaded = store.load().unwrap();
    assert_eq!(reloaded.pending_exit_plans.len(), 2);
    assert_eq!(reloaded.pending_exit_plans[&second.entry_order_id], second);
    let revised = &reloaded.pending_exit_plans[&first.entry_order_id];
    assert_eq!(revised.take_profit_price, Some(price("7.25")));
    assert_eq!(revised.exit_order_ids.len(), 1);
    let orders = broker.list_open_orders().await.unwrap();
    assert_eq!(orders.len(), 2);
    unchanged(&orders, revised);
    unchanged(&orders, &second);
    process.kill().await.unwrap();
}
