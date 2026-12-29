use super::*;

#[test]
fn durable_intent_write_reports_io_failure_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let parent = dir.path().join("state");
    let store = RuntimeStateStore::new(parent.join("orders.json"));
    let mut state = AgentRuntimeState::default();
    let record = serde_json::from_value(serde_json::json!({
        "client_order_id": "ag_entry_1",
        "symbol": "SPY",
        "side": OrderSide::Buy,
        "created_at_utc": Utc::now().to_rfc3339(),
    }))
    .unwrap();
    state.record_pending_order("ag_entry_1", record);
    let persist = || write_runtime_state(&store, &state, &BTreeSet::new(), &BTreeSet::new());
    std::fs::write(&parent, b"not a directory").unwrap();
    assert!(persist().is_err());
    std::fs::remove_file(parent).unwrap();
    persist().unwrap();
    assert_eq!(store.load().unwrap().pending_orders, state.pending_orders);
}

#[test]
fn option_entries_require_fresh_chain_and_contract_at_receipt() {
    let received: DateTime<Utc> = "2026-06-01T15:00:01Z".parse().unwrap();
    let mut raw = serde_json::json!({
        "symbol":"NVDA", "status":"ok", "spot_price":150.0,
        "as_of_utc":"2026-06-01T15:00:00Z",
        "contracts":[{"expiration":"2026-06-19","option_type":"CALL","strike":150,
            "bid":15.0,"ask":15.5,"volume":500,"open_interest":1000,
            "quote_as_of_utc":"2026-06-01T14:59:59Z"}]
    });
    let check = |value: &Value| {
        filter_and_curate_option_chain_inner(
            value,
            "NVDA",
            None,
            received.date_naive(),
            None,
            Some((received, 300)),
            None,
        )
        .is_some()
    };
    assert!(check(&raw));
    for field in ["/as_of_utc", "/contracts/0/quote_as_of_utc"] {
        let original = raw.pointer(field).unwrap().clone();
        for bad in [
            Value::Null,
            "".into(),
            "2026-06-01T14:55:00Z".into(),
            "2026-06-01T15:00:02Z".into(),
        ] {
            *raw.pointer_mut(field).unwrap() = bad;
            assert!(!check(&raw), "{field}");
        }
        *raw.pointer_mut(field).unwrap() = original;
    }
}

#[tokio::test]
async fn journal_and_gateway_failure_e2e_preserves_prior_order_and_releases_only_unsent() {
    // A bound, non-listening port gives the real HTTP adapter a connection failure.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let broker = TradeGatewayBroker::new(
        format!("http://{}", socket.local_addr().unwrap()),
        None,
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ledger = VelocityLedger::new(dir.path().join("velocity.json"));
    let parent = dir.path().join("state");
    let store = RuntimeStateStore::new(parent.join("orders.json"));
    let mut state = AgentRuntimeState::default();
    let prefix = agent_order_id_prefix("orders");
    for symbol in ["SPY", "QQQ"] {
        let cid = format!("{prefix}{symbol}");
        let now = Utc::now();
        let quantity = FixedDecimal::from_i64(1).unwrap();
        let order: OrderIntent = serde_json::from_value(serde_json::json!({
            "client_order_id":cid,"symbol":symbol,"asset_type":AssetType::Equity,
            "side":OrderSide::Buy,"order_type":OrderType::Limit,"quantity":quantity,
            "limit_price":quantity,"rationale":"journal boundary"
        }))
        .unwrap();
        ledger
            .record_entry(
                VelocityEntry {
                    agent_id: "orders".into(),
                    timestamp_utc: now.to_rfc3339(),
                    execution_env: ExecutionEnv::Paper,
                    symbol: symbol.into(),
                    notional_usd: quantity,
                    risk_effect: PermissionRiskEffect::RiskIncreasing,
                    client_order_id: cid.clone(),
                },
                now,
            )
            .unwrap();
        let record = serde_json::from_value(serde_json::json!({
            "client_order_id":cid,"symbol":symbol,"side":OrderSide::Buy,
            "created_at_utc":now.to_rfc3339()
        }))
        .unwrap();
        state.record_pending_order(&cid, record);
        if symbol == "QQQ" {
            std::fs::rename(&parent, dir.path().join("prior")).unwrap();
            std::fs::write(&parent, b"unwritable path").unwrap();
        }
        let result = submission_recovery::journal_then_submit(
            &store,
            &mut state,
            &BTreeSet::new(),
            &BTreeSet::new(),
            &cid,
            Some(&ledger),
            broker.submit_order(&order, order.limit_price),
        )
        .await;
        if symbol == "SPY" {
            assert!(
                matches!(result, Ok(Err(BrokerError::Transport(_)))),
                "{result:?}"
            );
            state = store.load().unwrap();
            submission_recovery::recover(&broker, &store, &mut state, &ledger)
                .await
                .unwrap();
            assert!(submission_recovery::unresolved(&state, "SPY", None));
        } else {
            assert!(result.is_err());
        }
    }
    assert!(!submission_recovery::unresolved(&state, "QQQ", None));
    let saved = RuntimeStateStore::new(dir.path().join("prior/orders.json"))
        .load()
        .unwrap();
    assert_eq!(state.pending_orders, saved.pending_orders);
    let entries = ledger.load_entries().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].symbol, "SPY");
}

#[tokio::test]
async fn unacknowledged_plan_is_ineligible_until_gateway_callback_e2e() {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let broker = TradeGatewayBroker::new(
        format!("http://{}", socket.local_addr().unwrap()),
        None,
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("plans.json"));
    let now = Utc::now().to_rfc3339();
    let n = |v| FixedDecimal::from_i64(v).unwrap();
    let plan: PendingExitPlan = serde_json::from_value(serde_json::json!({
        "entry_order_id":"","client_order_id":"entry","symbol":"SPY","side":OrderSide::Buy,
        "asset_type":AssetType::Equity,"qty":n(3),"entry_price":n(100),"take_profit_price":n(110),
        "stop_loss_price":n(95),"created_at_utc":now,"updated_at_utc":now,
    }))
    .unwrap();
    store.update(|s| s.record_pending_exit_plan(plan)).unwrap();
    let snapshot = AccountSnapshot {
        positions: vec![crate::risk::PositionSnapshot {
            symbol: "SPY".into(),
            asset_type: AssetType::Equity,
            quantity: n(5),
            avg_cost: n(96),
            mark_price: n(100),
            market_value: n(500),
            unrealized_pnl: n(20),
            option_type: None,
            strike: None,
            expiration: None,
        }],
        ..Default::default()
    };
    let policy = RiskPolicy::default();
    let result = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &policy,
        &snapshot,
        &[],
        None,
        true,
    )
    .await;
    assert_eq!(result.unprotected_holdings.len(), 1);
    assert!(result.unprotected_holdings[0]
        .reason
        .contains("NO recovered local target plan"));
    assert!(result.auto_armed_refs.is_empty());
    // A broker ID with no confirmed fill must not change that decision.
    let acknowledged = store
        .update(|s| {
            let mut pending = s.pending_exit_plans.remove("entry").unwrap();
            pending.entry_order_id = "broker".into();
            s.record_pending_exit_plan(pending);
            s.record_pending_order("broker", serde_json::from_value(serde_json::json!({
            "client_order_id":"entry","symbol":"SPY","side":OrderSide::Buy,"created_at_utc":now
        })).unwrap());
        })
        .unwrap();
    assert!(!acknowledged.can_reconcile_plan(&acknowledged.pending_exit_plans["broker"]));
    let result = ExitOrderManager::reconcile_unprotected_positions(
        &broker,
        &store,
        &policy,
        &snapshot,
        &[],
        None,
        true,
    )
    .await;
    assert_eq!(result.unprotected_holdings.len(), 1);
    assert!(result.unprotected_holdings[0]
        .reason
        .contains("NO recovered local target plan"));
    let event: OrderFillCallbackEvent = serde_json::from_value(serde_json::json!({
        "fill_id":"fill","order_id":"broker","client_order_id":"entry","symbol":"SPY",
        "side":"buy","filled_qty":"3","filled_avg_price":"100","armed_exit_order_ids":["gateway-exit"],
    })).unwrap();
    let receive = || ExitOrderManager::on_entry_fill(&broker, &store, &policy, &event);
    use crate::exit_manager::ExitFillOutcome;
    assert!(matches!(
        receive().await.unwrap(),
        ExitFillOutcome::AlreadyProtected { .. }
    ));
    assert_eq!(
        receive().await.unwrap(),
        ExitFillOutcome::DuplicateFillIgnored
    );
    let disk = store.load().unwrap();
    assert!(!disk.pending_exit_plans.contains_key("entry"));
    assert!(disk.can_reconcile_plan(&disk.pending_exit_plans["broker"]));
    assert_eq!(
        disk.pending_exit_plans["broker"].exit_order_ids,
        ["gateway-exit"]
    );
}

#[tokio::test]
async fn full_journal_keeps_oldest_ticket_and_rejects_racing_submission_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("pending.json"));
    let mut state = AgentRuntimeState::default();
    let record = |id: &str| -> PendingOrderRecord {
        serde_json::from_value(serde_json::json!({
            "client_order_id":id,"symbol":"SPY","side":OrderSide::Buy,
            "created_at_utc":Utc::now().to_rfc3339()
        }))
        .unwrap()
    };
    for i in 0..crate::state::MAX_PENDING_ORDER_RECORDS - 1 {
        let id = format!("entry-{i}");
        state.record_pending_order(&id, record(&id));
    }
    state
        .pending_gateway_tickets
        .insert("entry-0".into(), "oldest".into());
    store.save(&state).unwrap();
    state.record_pending_order("cycle", record("cycle"));
    store
        .update(|s| s.record_pending_order("manual", record("manual")))
        .unwrap();
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let broker = TradeGatewayBroker::new(
        format!("http://{}", socket.local_addr().unwrap()),
        None,
        ExecutionEnv::Paper,
        true,
        false,
        false,
    )
    .unwrap();
    let order: OrderIntent = serde_json::from_value(serde_json::json!({
        "client_order_id":"cycle","symbol":"SPY","side":OrderSide::Buy,
        "asset_type":AssetType::Equity,"order_type":OrderType::Limit,
        "quantity":FixedDecimal::ONE,"limit_price":FixedDecimal::ONE,"rationale":"capacity"
    }))
    .unwrap();
    let result = submission_recovery::journal_then_submit(
        &store,
        &mut state,
        &BTreeSet::new(),
        &BTreeSet::new(),
        "cycle",
        None,
        broker.submit_order(&order, order.limit_price),
    )
    .await;
    assert!(result.unwrap_err().to_string().contains("no free slot"));
    assert!(store
        .update(|s| s.record_pending_order("overflow", record("overflow")))
        .is_err());
    let full = store.load().unwrap();
    assert!(!full.can_journal_order());
    assert!(full.pending_orders.contains_key("manual"));
    assert!(!full.pending_orders.contains_key("cycle"));
    assert!(!full.pending_orders.contains_key("overflow"));
    assert!(full.pending_orders.contains_key("entry-0"));
    assert_eq!(full.pending_gateway_tickets["entry-0"], "oldest");
    assert_eq!(
        full.pending_orders.len(),
        crate::state::MAX_PENDING_ORDER_RECORDS
    );
}

#[test]
fn active_exit_capacity_retains_plans_until_verified_zero_fill_cancellation_e2e() {
    let dir = tempfile::tempdir().unwrap();
    let store = RuntimeStateStore::new(dir.path().join("plans.json"));
    let mut state = AgentRuntimeState::default();
    let now = Utc::now().to_rfc3339();
    let plan = |id: &str| -> PendingExitPlan {
        serde_json::from_value(serde_json::json!({
            "entry_order_id":id,"client_order_id":format!("entry-{id}"),"symbol":"SPY",
            "side":OrderSide::Buy,"asset_type":AssetType::Equity,"qty":FixedDecimal::ONE,
            "created_at_utc":now,"updated_at_utc":now
        }))
        .unwrap()
    };
    for i in 0..crate::state::MAX_PENDING_ORDER_RECORDS {
        state.record_pending_exit_plan(plan(&i.to_string()));
    }
    state.record_pending_order(
        "0",
        serde_json::from_value(serde_json::json!({
            "client_order_id":"entry-0","symbol":"SPY","side":OrderSide::Buy,"created_at_utc":now
        }))
        .unwrap(),
    );
    store.save(&state).unwrap();
    state.record_pending_exit_plan(plan("extra"));
    assert!(store.save(&state).is_err());
    assert!(store
        .update(|s| s.record_pending_exit_plan(plan("extra")))
        .is_err());
    let persisted = store.load().unwrap();
    assert_eq!(persisted.pending_exit_plans["0"], plan("0"));
    assert!(!persisted.pending_exit_plans.contains_key("extra"));
    let mut status = crate::broker::OrderStatusSnapshot {
        broker_order_ref: "0".into(),
        client_order_id: "entry-0".into(),
        symbol: "SPY".into(),
        status: "new".into(),
        quantity: FixedDecimal::ONE,
        filled_quantity: FixedDecimal::ZERO,
        filled_avg_price: None,
        filled_at_utc: None,
    };
    store
        .update(|s| {
            assert!(!submission_recovery::retire_unfilled(s, "0", &status));
            status.status = "canceled".into();
            status.filled_quantity = FixedDecimal::ONE;
            assert!(!submission_recovery::retire_unfilled(s, "0", &status));
            status.filled_quantity = FixedDecimal::ZERO;
            status.client_order_id = "different".into();
            assert!(!submission_recovery::retire_unfilled(s, "0", &status));
            status.client_order_id = "entry-0".into();
            status.filled_at_utc = Some(now.clone());
            assert!(!submission_recovery::retire_unfilled(s, "0", &status));
            status.filled_at_utc = None;
            let mut already_canceled = s.clone();
            already_canceled
                .pending_exit_plans
                .get_mut("0")
                .unwrap()
                .status = PendingExitPlanStatus::Canceled;
            assert!(submission_recovery::retire_unfilled(
                &mut already_canceled,
                "0",
                &status
            ));
            assert!(submission_recovery::retire_unfilled(s, "0", &status));
        })
        .unwrap();
    store
        .update(|s| s.record_pending_exit_plan(plan("extra")))
        .unwrap();
    let after = store.load().unwrap();
    assert!(!after.pending_exit_plans.contains_key("0"));
    assert_eq!(after.pending_exit_plans["extra"], plan("extra"));
    assert_eq!(
        after.pending_exit_plans.len(),
        crate::state::MAX_PENDING_ORDER_RECORDS
    );
}
