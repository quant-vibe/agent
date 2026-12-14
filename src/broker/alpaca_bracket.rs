use super::alpaca::{
    asset_type_from_class, format_opt_dt, parse_alpaca_decimal, parse_alpaca_order_type,
    parse_alpaca_side, parse_optional_positive_decimal,
};
use crate::broker::{BrokerError, OpenOrder};
use crate::decimal::FixedDecimal;
use crate::risk::OrderType;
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

fn is_bracket_order_class(order: &Order) -> bool {
    order
        .order_class
        .as_deref()
        .is_some_and(|c| c.trim().eq_ignore_ascii_case("bracket"))
}

/// Pre-filter raw Alpaca wire orders before mapping so malformed unrelated historical `simple`/`oco`
/// rows cannot fail `list_open_orders` recovery.
pub(crate) fn is_raw_bracket_parent_wire(order: &Order) -> bool {
    is_bracket_order_class(order) && order.legs.as_ref().is_some_and(|legs| !legs.is_empty())
}

#[derive(Debug, Default)]
struct DetachedBracketParentGroup {
    has_stop: bool,
    has_limit: bool,
    leg_ids: BTreeSet<String>,
}

#[derive(Debug, Default)]
struct SymbolDetachedBracketState {
    wire_symbol: String,
    unlinked_leg_ids: BTreeSet<String>,
    by_parent: BTreeMap<String, DetachedBracketParentGroup>,
}

/// Tracks open bracket legs and parent IDs discovered from `status=open&nested=true` so hidden
/// `held` stop-loss legs are recovered per `parent_order_id` and per open leg ID.
#[derive(Debug, Default)]
pub(crate) struct OpenOrderScan {
    seen_ids: BTreeSet<String>,
    open_bracket_ids: BTreeSet<String>,
    open_bracket_parent_ids: BTreeSet<String>,
    covered_open_leg_ids: BTreeSet<String>,
    covered_parent_ids: BTreeSet<String>,
    by_symbol: BTreeMap<String, SymbolDetachedBracketState>,
}

/// Inspects an open order tree, deduplicating visible IDs and tracking top-level detached `bracket`
/// legs per `(symbol, parent_order_id)` or unlinked leg ID.
pub(crate) fn scan_open_order_tree(ord: &Order, in_nested_legs: bool, scan: &mut OpenOrderScan) {
    let clean_id = ord.id.trim();
    if !clean_id.is_empty() {
        scan.seen_ids.insert(clean_id.to_string());
    }

    let has_no_nested_legs = ord.legs.as_ref().is_none_or(Vec::is_empty);
    if !in_nested_legs
        && has_no_nested_legs
        && !is_terminal_alpaca_status(&ord.status)
        && is_bracket_order_class(ord)
    {
        let canon_sym = canonicalize_symbol(&ord.symbol);
        if !canon_sym.is_empty() {
            let entry = scan.by_symbol.entry(canon_sym).or_default();
            if entry.wire_symbol.is_empty() {
                let raw_sym = ord.symbol.trim().to_ascii_uppercase();
                if !raw_sym.is_empty() {
                    entry.wire_symbol = raw_sym;
                }
            }
            if !clean_id.is_empty() {
                scan.open_bracket_ids.insert(clean_id.to_string());
            }
            if let Some(pid) = ord
                .parent_order_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                scan.open_bracket_parent_ids.insert(pid.to_string());
                let group = entry.by_parent.entry(pid.to_string()).or_default();
                if !clean_id.is_empty() {
                    group.leg_ids.insert(clean_id.to_string());
                }
                match parse_alpaca_order_type(&ord.order_type) {
                    OrderType::Stop | OrderType::StopLimit => group.has_stop = true,
                    OrderType::Limit => group.has_limit = true,
                    OrderType::Market => {}
                }
            } else {
                entry.unlinked_leg_ids.insert(clean_id.to_string());
            }
        }
    }

    if let Some(ref legs) = ord.legs {
        for leg in legs {
            scan_open_order_tree(leg, true, scan);
        }
    }
}

/// Returns wire symbols holding any detached non-terminal `bracket` leg lacking a paired
/// `limit` + `stop`/`stop_limit` sibling in the same `parent_order_id` group, or unlinked to any
/// `parent_order_id`.
pub(crate) fn collect_orphan_bracket_symbols(scan: &OpenOrderScan) -> Vec<String> {
    scan.by_symbol
        .values()
        .filter(|st| {
            !st.wire_symbol.is_empty()
                && (!st.unlinked_leg_ids.is_empty()
                    || st.by_parent.values().any(|g| !g.has_stop || !g.has_limit))
        })
        .map(|st| st.wire_symbol.clone())
        .collect()
}

/// Returns `true` if `symbol` still has any orphan/unlinked detached `bracket` leg whose closed
/// parent has not yet been matched in `scan`, so crowded 500-row batches retry it singly.
pub(crate) fn symbol_needs_crowding_retry(scan: &OpenOrderScan, symbol: &str) -> bool {
    let canon = canonicalize_symbol(symbol);
    let Some(st) = scan.by_symbol.get(&canon) else {
        return false;
    };
    if st
        .unlinked_leg_ids
        .iter()
        .any(|lid| lid.is_empty() || !scan.covered_open_leg_ids.contains(lid))
    {
        return true;
    }
    st.by_parent.iter().any(|(pid, group)| {
        (!group.has_stop || !group.has_limit)
            && !scan.covered_parent_ids.contains(pid)
            && (group.leg_ids.is_empty()
                || group
                    .leg_ids
                    .iter()
                    .any(|lid| !scan.covered_open_leg_ids.contains(lid)))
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
        .or_else(|| {
            inherited_parent_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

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
/// [`OpenOrder`]s with `parent_order_id` backfilled when omitted on nested child legs.
pub(crate) fn flatten_open_order_tree(
    raw_orders: &[Order],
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

    let mut seen_ids = HashSet::new();
    for ord in raw_orders {
        push_recursive(ord, None, &mut seen_ids, out)?;
    }
    Ok(())
}

/// Extracts non-terminal hidden legs from closed `bracket` parents proven active by matching an
/// open bracket child ID or `parent_order_id`.
pub(crate) fn collect_recovered_bracket_legs(
    closed_bracket_parents: &[Order],
    scan: &mut OpenOrderScan,
    parent_backfills: &mut BTreeMap<String, String>,
) -> Result<Vec<OpenOrder>, BrokerError> {
    let mut recovered = Vec::new();

    for parent in closed_bracket_parents {
        if !is_raw_bracket_parent_wire(parent) {
            continue;
        }
        let Some(ref legs) = parent.legs else {
            continue;
        };
        let parent_id = parent.id.trim().to_string();
        let matched_open_ids: Vec<String> = legs
            .iter()
            .filter_map(|leg| {
                let lid = leg.id.trim();
                (!lid.is_empty() && scan.open_bracket_ids.contains(lid)).then(|| lid.to_string())
            })
            .collect();
        let parent_matches_open = (!parent_id.is_empty()
            && scan.open_bracket_parent_ids.contains(&parent_id))
            || !matched_open_ids.is_empty();
        if !parent_matches_open {
            continue;
        }

        if !parent_id.is_empty() {
            scan.covered_parent_ids.insert(parent_id.clone());
        }
        for lid in matched_open_ids {
            scan.covered_open_leg_ids.insert(lid.clone());
            if !parent_id.is_empty() {
                parent_backfills
                    .entry(lid)
                    .or_insert_with(|| parent_id.clone());
            }
        }

        for leg in legs {
            if is_terminal_alpaca_status(&leg.status) {
                continue;
            }
            let leg_id = leg.id.trim().to_string();
            if leg_id.is_empty() || !scan.seen_ids.insert(leg_id) {
                continue;
            }
            if let Some(mapped) = map_wire_order_to_open_order(
                leg,
                (!parent_id.is_empty()).then_some(parent_id.as_str()),
            )? {
                recovered.push(mapped);
            }
        }
    }

    Ok(recovered)
}

/// Propagates `parent_order_id` onto matched open detached bracket siblings so downstream exit
/// coverage deduplication pairs TP and recovered SL legs under one parent key.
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
            if let Some(pid) = parent_backfills.get(ord.broker_order_ref.trim()) {
                ord.parent_order_id = Some(pid.clone());
            }
        }
    }
}
