use super::*;

/// Portfolio-wide orders reserve shares, but only exits linked to this entry
/// can satisfy this entry's target or be increased on a later partial fill.
pub(super) struct Coverage {
    pub ids: Vec<String>,
    pub native: bool,
    pub attach: FixedDecimal,
    pub can_resize: bool,
    pub reserved_elsewhere: bool,
}

pub(super) fn for_entry(
    orders: &[OpenOrder],
    symbol: &str,
    side: OrderSide,
    entry: &str,
    plan_ids: &[String],
    filled: FixedDecimal,
    live: FixedDecimal,
) -> Coverage {
    let entry = entry.trim();
    let legacy = format!("exit_{entry}_auto");
    let mut native = false;
    let mut can_resize = false;
    let mut linked = Vec::new();
    let mut ids = Vec::new();
    for order in orders {
        let id = order.broker_order_ref.trim();
        if entry.is_empty()
            || id.is_empty()
            || !symbols_equal(&order.symbol, symbol)
            || order.side != side
            || !order.remaining_quantity.is_positive()
        {
            continue;
        }
        let cid = order.client_order_id.trim();
        let parent = order
            .parent_order_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let child = parent == Some(entry);
        let recorded = plan_ids.iter().any(|known| known.trim() == id);
        let owned = parent.is_none()
            && !is_gateway_owned_exit_cid(cid)
            && ((cid.len() >= 24
                && cid == deterministic_exit_client_order_id(entry, "auto", cid.len()))
                || cid == format!("exit_ag_{entry}_auto")
                || (!entry.starts_with("ag_") && cid == legacy));
        let tracked = parent.is_none()
            && recorded
            && (is_gateway_owned_exit_cid(cid) || cid.starts_with("exit_ag_"));
        if child || owned || tracked {
            native |= child;
            can_resize |= owned;
            linked.push(order.clone());
            ids.push(id.to_string());
        }
    }
    let reserved = covered_exit_qty_deduped(orders, symbol, side);
    let protected = covered_exit_qty_deduped(&linked, symbol, side);
    let remaining = |target: FixedDecimal, used| {
        target
            .checked_sub(used)
            .unwrap_or(FixedDecimal::ZERO)
            .max(FixedDecimal::ZERO)
    };
    Coverage {
        ids,
        native,
        attach: remaining(filled, protected).min(remaining(live, reserved)),
        can_resize,
        reserved_elsewhere: reserved >= live && protected < filled,
    }
}

impl Coverage {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_verified(
        self,
        store: &RuntimeStateStore,
        event: &OrderFillCallbackEvent,
        orders: &[OpenOrder],
        filled: FixedDecimal,
        price: FixedDecimal,
        side: OrderSide,
        asset_type: AssetType,
    ) -> Result<ExitFillOutcome, String> {
        if self.reserved_elsewhere || self.ids.is_empty() || self.attach.is_positive() {
            return Err(
                "position reserved without sufficient linked exits, retry verification".into(),
            );
        }
        let now = Utc::now().to_rfc3339();
        let status = if event
            .order_status
            .trim()
            .eq_ignore_ascii_case("partially_filled")
        {
            PendingExitPlanStatus::PartiallyProtected
        } else if self.native {
            PendingExitPlanStatus::ProtectedByNativeBracket
        } else {
            PendingExitPlanStatus::ExitOrderPlaced
        };
        let linked = || {
            orders
                .iter()
                .filter(|o| self.ids.contains(&o.broker_order_ref))
        };
        store
            .update(|state| {
                let key = state.find_exit_plan_key(&event.order_id, &event.client_order_id);
                let mut plan = key
                    .and_then(|k| state.pending_exit_plans.get(&k).cloned())
                    .unwrap_or_else(|| PendingExitPlan {
                        entry_order_id: event.order_id.clone(),
                        client_order_id: event.client_order_id.clone(),
                        symbol: canonicalize_symbol(&event.symbol),
                        asset_type,
                        side,
                        qty: filled,
                        entry_price: Some(price),
                        take_profit_price: linked().find_map(|o| o.limit_price),
                        stop_loss_price: linked().find_map(|o| o.stop_price),
                        stop_loss_limit_price: None,
                        bracket_attached_natively: self.native,
                        exit_order_ids: Vec::new(),
                        status,
                        created_at_utc: now.clone(),
                        updated_at_utc: now.clone(),
                    });
                if !plan.status.is_terminal() {
                    plan.entry_order_id = event.order_id.clone();
                    plan.status = status;
                    plan.qty = filled;
                    plan.bracket_attached_natively |= self.native;
                    for id in &self.ids {
                        if !plan.exit_order_ids.contains(id) {
                            plan.exit_order_ids.push(id.clone());
                        }
                    }
                    plan.updated_at_utc = now;
                    state.record_pending_exit_plan(plan);
                }
                state.mark_callback_fill_processed(&event.fill_id);
            })
            .map_err(|err| format!("failed persisting protected exit plan: {err}"))?;
        Ok(ExitFillOutcome::AlreadyProtected {
            exit_order_ids: self.ids,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::OrderType;

    #[test]
    fn foreign_lot_cannot_resize_or_cover_a_new_entry() {
        let qty = |n| FixedDecimal::from_i64(n).unwrap();
        let mut prior = OpenOrder {
            broker_order_ref: "prior".into(),
            client_order_id: "exit_ag_lot-A_auto".into(),
            symbol: "NVDA".into(),
            asset_type: AssetType::Equity,
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: qty(3),
            filled_quantity: qty(0),
            remaining_quantity: qty(3),
            notional: None,
            limit_price: Some(qty(150)),
            stop_price: None,
            status: "new".into(),
            order_class: None,
            time_in_force: None,
            submitted_at_utc: None,
            parent_order_id: None,
        };
        let check = |orders: &[OpenOrder]| {
            for_entry(
                orders,
                "NVDA",
                OrderSide::Sell,
                "lot-B",
                &[],
                qty(5),
                qty(8),
            )
        };
        let other = check(std::slice::from_ref(&prior));
        assert_eq!(other.attach, qty(5));
        assert!(!other.can_resize);
        assert!(other.ids.is_empty());
        let mut own = prior.clone();
        own.client_order_id = "exit_ag_lot-B_auto".into();
        own.broker_order_ref = "own".into();
        let linked = check(std::slice::from_ref(&own));
        assert!(linked.can_resize);
        assert_eq!(linked.attach, qty(2));
        let mixed = check(&[prior.clone(), own]);
        assert_eq!(mixed.attach, qty(2));
        assert_eq!(mixed.ids, ["own"]);
        prior.client_order_id = "exit_ag_lot-B_extra_auto".into();
        let collision = check(std::slice::from_ref(&prior));
        assert!(!collision.can_resize && collision.ids.is_empty());
        prior.client_order_id = "exit_tp_123".into();
        let gateway = |n| {
            for_entry(
                std::slice::from_ref(&prior),
                "NVDA",
                OrderSide::Sell,
                "lot-B",
                &["prior".to_owned()],
                qty(n),
                qty(8),
            )
        };
        assert!(!gateway(3).can_resize);
        assert_eq!(gateway(3).attach, qty(0));
        assert_eq!(gateway(5).attach, qty(2));
        let long_id = "60c1d29a-7ccb-4a24-b0a8-b140f1811082";
        prior.client_order_id = deterministic_exit_client_order_id(long_id, "auto", 48);
        let replay = for_entry(
            std::slice::from_ref(&prior),
            "NVDA",
            OrderSide::Sell,
            long_id,
            &[],
            qty(3),
            qty(8),
        );
        assert_eq!(replay.attach, qty(0));
        assert_eq!(replay.ids, ["prior"]);
        prior.client_order_id = "manual".into();
        prior.remaining_quantity = qty(8);
        prior.quantity = qty(8);
        let manual = check(std::slice::from_ref(&prior));
        assert!(manual.reserved_elsewhere && manual.ids.is_empty() && !manual.can_resize);
        let dir = tempfile::tempdir().unwrap();
        let store = RuntimeStateStore::new(dir.path().join("state.json"));
        let event: OrderFillCallbackEvent = serde_json::from_value(serde_json::json!({
            "fill_id":"partial","order_id":"lot-B","client_order_id":"cid-b",
            "symbol":"NVDA","side":"buy","filled_qty":"5","filled_avg_price":"120",
        }))
        .unwrap();
        let save = |c: Coverage, orders: &[OpenOrder]| {
            c.record_verified(
                &store,
                &event,
                orders,
                qty(5),
                qty(120),
                OrderSide::Buy,
                AssetType::Equity,
            )
        };
        assert!(save(manual, std::slice::from_ref(&prior)).is_err());
        let before = store.load().unwrap();
        assert!(before.pending_exit_plans.is_empty());
        assert!(!before.is_callback_fill_processed("partial"));
        prior.quantity = qty(3);
        prior.remaining_quantity = qty(3);
        let mut own = prior.clone();
        own.quantity = qty(5);
        own.remaining_quantity = qty(5);
        own.client_order_id = "exit_ag_lot-B_auto".into();
        own.limit_price = Some(qty(145));
        own.broker_order_ref = "b-exit".into();
        let orders = [prior, own];
        assert!(matches!(
            save(check(&orders), &orders).unwrap(),
            ExitFillOutcome::AlreadyProtected { .. }
        ));
        let after = store.load().unwrap();
        assert!(after.is_callback_fill_processed("partial"));
        let plan = &after.pending_exit_plans["lot-B"];
        assert_eq!(plan.status, PendingExitPlanStatus::ExitOrderPlaced);
        assert_eq!(plan.exit_order_ids, ["b-exit"]);
        assert_eq!(plan.take_profit_price, Some(qty(145)));
    }
}
