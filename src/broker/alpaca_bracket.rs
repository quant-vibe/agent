use super::alpaca::{
    asset_type_from_class, format_opt_dt, parse_alpaca_decimal, parse_alpaca_order_type,
    parse_alpaca_side, parse_optional_positive_decimal,
};
use crate::broker::{BrokerError, OpenOrder};
use crate::decimal::FixedDecimal;
use crate::symbols::canonicalize_symbol;
use alpaca_markets::Order;
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub(crate) const CLOSED_BRACKET_SYMBOL_CHUNK: usize = 25;
pub(crate) const CLOSED_BRACKET_RECOVERY_LIMIT: u16 = 500;

/// Returns `true` if `status` is an Alpaca terminal order status.
///
/// Non-terminal statuses such as `"held"`, `"new"`, `"accepted"`, and `"partially_filled"`
/// remain active working legs and return `false`.
pub(crate) fn is_terminal_alpaca_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "filled"
            | "canceled"
            | "cancelled"
            | "replaced"
            | "expired"
            | "rejected"
            | "suspended"
            | "done_for_day"
    )
}

/// Returns `true` when the raw Alpaca wire order has `order_class == "bracket"`.
///
/// Explicitly excludes `"oto"`, `"oco"`, and `"simple"` orders so single-exit `oto` parents
/// never trigger false bracket recovery or contaminate fail-closed mapping.
pub(crate) fn is_raw_bracket_parent_wire(order: &Order) -> bool {
    order
        .order_class
        .as_deref()
        .is_some_and(|c| c.trim().eq_ignore_ascii_case("bracket"))
}

/// Tracks open bracket parents and detached child legs discovered from `status=open&nested=true`
/// so we can recover `held` stop-loss legs per `parent_order_id` without whole-symbol blind spots.
#[derive(Debug, Default)]
pub(crate) struct OpenOrderScan {
    pub(crate) open_parent_ids: HashSet<String>,
    /// `canonical_symbol -> (parent_order_id -> count of non-terminal child legs already seen)`.
    pub(crate) detached_by_symbol_parent: BTreeMap<String, BTreeMap<String, usize>>,
    /// Detached bracket `parent_order_id`s already resolved via `status=closed&nested=true`.
    pub(crate) resolved_parent_ids: HashSet<String>,
}

/// Inspects an order (and recursively its nested `legs`) from `status=open&nested=true`.
pub(crate) fn scan_open_order_tree(
    ord: &Order,
    inherited_parent_id: Option<&str>,
    scan: &mut OpenOrderScan,
) {
    let has_nested_legs = ord.legs.as_ref().is_some_and(|l| !l.is_empty());
    let own_parent_id = ord
        .parent_order_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or(inherited_parent_id);

    if (has_nested_legs || (is_raw_bracket_parent_wire(ord) && own_parent_id.is_none()))
        && !ord.id.trim().is_empty()
    {
        scan.open_parent_ids.insert(ord.id.trim().to_string());
    }

    if let Some(pid) = own_parent_id {
        if is_raw_bracket_parent_wire(ord)
            && !is_terminal_alpaca_status(&ord.status)
            && !scan.open_parent_ids.contains(pid)
        {
            let sym = canonicalize_symbol(&ord.symbol);
            if !sym.is_empty() {
                *scan
                    .detached_by_symbol_parent
                    .entry(sym)
                    .or_default()
                    .entry(pid.to_string())
                    .or_insert(0) += 1;
            }
        }
    }

    if let Some(ref legs) = ord.legs {
        let next_parent = (!ord.id.trim().is_empty())
            .then_some(ord.id.trim())
            .or(own_parent_id);
        for leg in legs {
            scan_open_order_tree(leg, next_parent, scan);
        }
    }
}

/// Returns sorted canonical symbols containing at least one unresolved detached `bracket`
/// `parent_order_id` with fewer than 2 non-terminal legs in `status=open`.
pub(crate) fn collect_orphan_bracket_symbols(scan: &OpenOrderScan) -> Vec<String> {
    let mut syms = BTreeSet::new();
    for (sym, parents) in &scan.detached_by_symbol_parent {
        if parents.iter().any(|(pid, &count)| {
            !scan.open_parent_ids.contains(pid)
                && !scan.resolved_parent_ids.contains(pid)
                && count < 2
        }) {
            syms.insert(sym.clone());
        }
    }
    syms.into_iter().collect()
}

/// Returns `true` if `symbol` still has an unresolved detached bracket parent after a batched page.
pub(crate) fn symbol_needs_crowding_retry(scan: &OpenOrderScan, symbol: &str) -> bool {
    let Some(parents) = scan.detached_by_symbol_parent.get(symbol) else {
        return false;
    };
    parents.iter().any(|(pid, &count)| {
        !scan.open_parent_ids.contains(pid) && !scan.resolved_parent_ids.contains(pid) && count < 2
    })
}

/// Maps a single wire [`Order`] into [`OpenOrder`] with fail-closed decimal parsing (`?`).
pub(crate) fn map_wire_order_to_open_order(
    o: &Order,
    inherited_parent_id: Option<&str>,
) -> Result<Option<OpenOrder>, BrokerError> {
    if is_terminal_alpaca_status(&o.status) {
        return Ok(None);
    }
    let symbol = canonicalize_symbol(&o.symbol);
    if symbol.is_empty() {
        return Ok(None);
    }
    let Some(side) = parse_alpaca_side(&o.side) else {
        return Ok(None);
    };
    let asset_type = asset_type_from_class(o.asset_class.as_ref());
    let order_type = parse_alpaca_order_type(&o.order_type);
    let quantity = parse_optional_positive_decimal("order.qty", o.qty.as_deref())?
        .unwrap_or(FixedDecimal::ZERO);
    let notional = parse_optional_positive_decimal("order.notional", o.notional.as_deref())?;
    let filled_quantity =
        parse_alpaca_decimal("order.filled_qty", o.filled_qty.as_deref().unwrap_or(""))?;
    let remaining_quantity = quantity
        .checked_sub(filled_quantity)
        .unwrap_or(FixedDecimal::ZERO)
        .max(FixedDecimal::ZERO);
    let parent_order_id = o
        .parent_order_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| inherited_parent_id.map(str::to_string));

    Ok(Some(OpenOrder {
        broker_order_ref: o.id.clone(),
        client_order_id: o.client_order_id.clone(),
        symbol,
        asset_type,
        side,
        order_type,
        quantity,
        filled_quantity,
        remaining_quantity,
        notional,
        limit_price: parse_optional_positive_decimal(
            "order.limit_price",
            o.limit_price.as_deref(),
        )?,
        stop_price: parse_optional_positive_decimal("order.stop_price", o.stop_price.as_deref())?,
        status: o.status.clone(),
        order_class: o
            .order_class
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        time_in_force: (!o.time_in_force.trim().is_empty()).then(|| o.time_in_force.clone()),
        submitted_at_utc: format_opt_dt(o.submitted_at.or(o.created_at)),
        parent_order_id,
    }))
}

/// Flattens an `open` response tree (top-level orders + nested `legs`) into deduplicated
/// [`OpenOrder`]s with `parent_order_id` backfilled when omitted on child legs.
pub(crate) fn flatten_open_order_tree(
    raw_orders: &[Order],
    seen_ids: &mut HashSet<String>,
    out: &mut Vec<OpenOrder>,
) -> Result<(), BrokerError> {
    fn push_recursive(
        o: &Order,
        inherited_parent_id: Option<&str>,
        seen_ids: &mut HashSet<String>,
        out: &mut Vec<OpenOrder>,
    ) -> Result<(), BrokerError> {
        let ord_id = o.id.trim();
        let should_push = ord_id.is_empty() || !seen_ids.contains(ord_id);
        if should_push {
            if let Some(mapped) = map_wire_order_to_open_order(o, inherited_parent_id)? {
                if !ord_id.is_empty() {
                    seen_ids.insert(ord_id.to_string());
                }
                out.push(mapped);
            }
        }
        if let Some(ref legs) = o.legs {
            let next_parent = (!ord_id.is_empty())
                .then_some(ord_id)
                .or(inherited_parent_id);
            for leg in legs {
                push_recursive(leg, next_parent, seen_ids, out)?;
            }
        }
        Ok(())
    }

    for ord in raw_orders {
        push_recursive(ord, None, seen_ids, out)?;
    }
    Ok(())
}

/// Extracts non-terminal bracket legs (notably `status="held"` stops) from pre-filtered raw
/// `order_class == "bracket"` closed parent orders, deduplicating by order ID and recording
/// `parent_order_id` backfills.
pub(crate) fn collect_recovered_bracket_legs(
    closed_bracket_orders: &[Order],
    scan: &mut OpenOrderScan,
    seen_ids: &mut HashSet<String>,
    parent_backfills: &mut BTreeMap<String, String>,
) -> Result<Vec<OpenOrder>, BrokerError> {
    let mut recovered = Vec::new();

    for ord in closed_bracket_orders {
        if !is_raw_bracket_parent_wire(ord) {
            continue;
        }
        let top_id = ord.id.trim();
        let sym = canonicalize_symbol(&ord.symbol);
        let is_unresolved_detached = |pid: &str| -> bool {
            !pid.is_empty()
                && !scan.open_parent_ids.contains(pid)
                && scan
                    .detached_by_symbol_parent
                    .get(&sym)
                    .is_some_and(|m| m.contains_key(pid))
        };

        // Case 1: Parent closed order with nested `legs`.
        if let Some(ref legs) = ord.legs {
            if !top_id.is_empty() && is_unresolved_detached(top_id) {
                scan.resolved_parent_ids.insert(top_id.to_string());
                for leg in legs {
                    let leg_id = leg.id.trim();
                    if !leg_id.is_empty() {
                        parent_backfills
                            .entry(leg_id.to_string())
                            .or_insert_with(|| top_id.to_string());
                    }
                    if !is_terminal_alpaca_status(&leg.status)
                        && (leg_id.is_empty() || seen_ids.insert(leg_id.to_string()))
                    {
                        if let Some(mapped) = map_wire_order_to_open_order(leg, Some(top_id))? {
                            recovered.push(mapped);
                        }
                    }
                }
            }
        }

        // Case 2: Non-terminal detached leg surfaced directly in `status=all`/`closed` response.
        if let Some(pid) = ord
            .parent_order_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if is_unresolved_detached(pid) && !is_terminal_alpaca_status(&ord.status) {
                if !top_id.is_empty() {
                    parent_backfills
                        .entry(top_id.to_string())
                        .or_insert_with(|| pid.to_string());
                }
                if top_id.is_empty() || seen_ids.insert(top_id.to_string()) {
                    if let Some(mapped) = map_wire_order_to_open_order(ord, Some(pid))? {
                        recovered.push(mapped);
                    }
                }
            }
        }
    }

    Ok(recovered)
}

/// Backfills missing `parent_order_id` on previously collected open orders.
pub(crate) fn backfill_parent_order_ids(
    orders: &mut [OpenOrder],
    parent_backfills: &BTreeMap<String, String>,
) {
    for ord in orders {
        let missing_parent = ord
            .parent_order_id
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty);
        if missing_parent {
            if let Some(pid) = parent_backfills.get(&ord.broker_order_ref) {
                ord.parent_order_id = Some(pid.clone());
            }
        }
    }
}
