//! Match closing acknowledgments to the submitted order before claiming protection.
use super::*;

pub(super) fn verify(created: &pb::Order, intent: &OrderIntent) -> Result<(), BrokerError> {
    if !intent.reduce_only
        && !matches!(
            intent.position_intent,
            Some(PositionIntentKind::BuyToClose | PositionIntentKind::SellToClose)
        )
    {
        return Ok(());
    }
    let snapshot =
        order_proto_to_status(created.clone()).map_err(|_| BrokerError::SubmissionUnknown)?;
    let filled = snapshot.filled_quantity;
    let total = snapshot.quantity;
    let consistent = match snapshot.status.as_str() {
        "partially_filled" => filled.is_positive() && filled < total,
        "filled" => filled == total,
        "new" | "submitted" | "accepted" => filled.is_zero(),
        status => crate::broker::is_final_cancellation(status) && filled < total,
    };
    if !consistent
        || !total.is_positive()
        || filled.is_negative()
        || total != intent.quantity
        || snapshot.broker_order_ref.trim().is_empty()
        || snapshot.broker_order_ref == intent.client_order_id
        || intent.client_order_id.trim().is_empty()
        || snapshot.client_order_id != intent.client_order_id
        || side_from_pb(created.side) != Some(intent.side)
        || snapshot.symbol != canonicalize_symbol(&intent.symbol)
    {
        return Err(BrokerError::SubmissionUnknown);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_acknowledgment_rejects_unrelated_or_impossible_orders_on_both_wires() {
        let intent: OrderIntent = serde_json::from_value(serde_json::json!({
            "client_order_id":"close", "symbol":"SPY","side":OrderSide::Sell,
            "asset_type":AssetType::Equity,"order_type":OrderType::Limit,
            "quantity":"3", "limit_price":"100", "reduce_only":true, "rationale":"close"
        }))
        .unwrap();
        let data = serde_json::json!({
            "client_order_id":"close","id":"broker","symbol":"SPY","side":"sell",
            "status":"new","qty":"3","filled_qty":"0"
        });
        let check = |v: &Value, expected: bool| {
            let order = decode_submission(false, &serde_json::to_vec(v).unwrap()).unwrap();
            let binary = decode_submission(true, &order.encode_to_vec()).unwrap();
            for decoded in [order, binary] {
                let result = verify(&decoded, &intent);
                if expected {
                    result.unwrap();
                } else {
                    assert!(matches!(result, Err(BrokerError::SubmissionUnknown)), "{v}");
                }
            }
        };
        check(&data, true);
        for (field, value) in [
            ("client_order_id", ""),
            ("client_order_id", "other"),
            ("id", ""),
            ("id", "close"),
            ("side", "buy"),
            ("symbol", "QQQ"),
            ("qty", "0"),
            ("qty", "2"),
            ("status", ""),
            ("status", "unrecognized"),
            ("status", "held"),
            ("filled_qty", "3"),
            ("status", "partially_filled"),
        ] {
            let mut changed = data.clone();
            changed[field] = value.into();
            check(&changed, false);
        }
        let mut partial = data;
        partial["status"] = "partially_filled".into();
        partial["filled_qty"] = "1".into();
        check(&partial, true);
        partial["filled_qty"] = "3".into();
        check(&partial, false);
        assert_eq!(
            order_status_to_str(pb::OrderStatus::Submitted as i32, "mystery"),
            "unknown"
        );
        assert_eq!(order_status_to_str(0, ""), "unknown");
    }
}
