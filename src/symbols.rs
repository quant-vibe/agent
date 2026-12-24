//! Canonical US equity share-class symbol normalization (`BRK.B` <-> `BRK-B`,
//! `BRK.A` <-> `BRK-A`, `BF.B` <-> `BF-B`, `BF.A` <-> `BF-A`, etc.).
//!
//! Single source of truth used across broker adapters (Alpaca requires dotted
//! `BRK.B`), Dexter grounding (`BRK.B.<metric>` and `BRK-B.<metric>`), risk
//! gates, permission rules, approval hashing, and platform data fetches so
//! dotted/dashed share-class tickers never drift or regress.

use crate::broker::alpaca::parse_occ_option_symbol_full;

/// Allowed single-letter US share classes (`BRK.A`, `BRK.B`, `BF.A`, `BF.B`,
/// `MOG.A`, `MOG.B`, `HEI.A`, `LEN.B`, `CWEN.A`, `MKC.V`, etc.).
/// Intentionally excludes foreign exchange suffixes like `.L` (London).
const US_SHARE_CLASS_LETTERS: &[u8] = b"ABCV";

/// Parses a US share-class ticker (`BRK.B`, `BRK-B`, `BRK/B`, `BF.B`, `BF-A`, etc.)
/// into `(root, class_char)`.
///
/// Strictly returns `None` for OCC option contracts, crypto pairs (`BTC-USD`),
/// standard single-segment tickers (`NVDA`), and multi-letter exchange suffixes.
pub fn parse_us_share_class(raw: &str) -> Option<(String, char)> {
    let up = raw.trim().to_ascii_uppercase();
    if up.is_empty() || up.len() > 8 {
        return None;
    }
    if parse_occ_option_symbol_full(&up).is_some() {
        return None;
    }
    let sep_idx = up.find(['.', '-', '/'])?;
    let root = &up[..sep_idx];
    let rest = &up[sep_idx + 1..];
    // Reject multiple separators or empty/wrong-length segments.
    if root.is_empty()
        || root.len() > 5
        || rest.len() != 1
        || !root.bytes().all(|b| b.is_ascii_uppercase())
    {
        return None;
    }
    let class_byte = rest.as_bytes()[0];
    if !US_SHARE_CLASS_LETTERS.contains(&class_byte) {
        return None;
    }
    Some((root.to_string(), class_byte as char))
}

/// Canonicalizes a ticker into QuantVibe's internal dotted uppercase form:
/// - `BRK-B`, `brk.b`, `BRK/B` -> `"BRK.B"`
/// - `BRK-A`, `brk.a` -> `"BRK.A"`
/// - `BF-B`, `bf.b` -> `"BF.B"`
/// - `BF-A`, `bf.a` -> `"BF.A"`
/// - Standard equities (`nvda`) -> `"NVDA"`
/// - OCC option contracts (`NVDA260619C00150000`) -> preserved uppercase verbatim
pub fn canonicalize_symbol(raw: &str) -> String {
    let up = raw.trim().to_ascii_uppercase();
    if let Some((root, class_ch)) = parse_us_share_class(&up) {
        return format!("{root}.{class_ch}");
    }
    up
}

/// Converts a symbol into Alpaca's required outbound ticker format (dotted share
/// class `BRK.B`, `BRK.A`, `BF.B`, `BF.A`; OCC contracts preserved verbatim).
pub fn to_alpaca_symbol(raw: &str) -> String {
    canonicalize_symbol(raw)
}

/// Returns the dash-separated alias (`BRK-B`, `BF-B`, etc.) for US share-class
/// tickers used by Yahoo/yfinance and some market data endpoints; `None` for
/// standard tickers and OCC option contracts.
pub fn to_dash_alias(raw: &str) -> Option<String> {
    parse_us_share_class(raw).map(|(root, class_ch)| format!("{root}-{class_ch}"))
}

/// Returns all canonical + alias representations of a symbol (dotted first,
/// followed by dash alias when applicable).
pub fn symbol_aliases(raw: &str) -> Vec<String> {
    let canon = canonicalize_symbol(raw);
    if canon.is_empty() {
        return Vec::new();
    }
    let mut out = vec![canon.clone()];
    if let Some(dash) = to_dash_alias(&canon) {
        if dash != canon {
            out.push(dash);
        }
    }
    out
}

/// Canonical case- and share-class-insensitive ticker equality
/// (`symbols_equal("BRK-B", "brk.b") == true`).
pub fn symbols_equal(a: &str, b: &str) -> bool {
    canonicalize_symbol(a) == canonicalize_symbol(b)
}

/// Maps well-known compact (separator-less) OCC US share-class roots to their
/// canonical dotted equity form (`BRKB` -> `BRK.B`, `BRKA` -> `BRK.A`,
/// `BFB` -> `BF.B`, `BFA` -> `BF.A`).
pub(crate) fn canonicalize_compact_share_class(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "BRKA" => Some("BRK.A"),
        "BRKB" => Some("BRK.B"),
        "BFA" => Some("BF.A"),
        "BFB" => Some("BF.B"),
        _ => None,
    }
}

/// Canonicalizes an underlying ticker or OCC option root to its consistent dotted
/// form (`BRKB` / `BRK-B` / `BRK.B` -> `BRK.B`, `BFB` / `BF-B` -> `BF.B`,
/// standard tickers preserved uppercase).
pub(crate) fn canonicalize_occ_underlying_root(raw: &str) -> String {
    if let Some(dotted) = canonicalize_compact_share_class(raw) {
        return dotted.to_string();
    }
    canonicalize_symbol(raw)
}

/// Returns a compact (separator-stripped) key for a US share-class ticker matching
/// [`US_SHARE_CLASS_LETTERS`] (`BRK.B` / `BRK-B` / `BRKB` -> `BRKB`, `HEI.A` -> `HEIA`).
/// Standard tickers, OCC contracts, and foreign suffixes (e.g. `AZN.L`) are unchanged.
pub(crate) fn compact_share_class(raw: &str) -> String {
    let canon = canonicalize_symbol(raw);
    if let Some((root, class_ch)) = parse_us_share_class(&canon) {
        return format!("{root}{class_ch}");
    }
    canon
}

fn compact_underlying_key(raw: &str) -> String {
    let up = raw.trim().to_ascii_uppercase();
    if let Some((root, _, _, _)) = parse_occ_option_symbol_full(&up) {
        return compact_share_class(&root);
    }
    compact_share_class(&up)
}

/// Returns `true` when `a` and `b` resolve to the same underlying root across
/// OCC option contracts and dotted/dashed/compact US share-class spellings
/// matching [`US_SHARE_CLASS_LETTERS`] (e.g. `BRK.B` <-> `BRKB260619C00450000`,
/// `BF-B` <-> `BFB`, `HEI.A` <-> `HEIA...`).
pub(crate) fn same_underlying(a: &str, b: &str) -> bool {
    let ka = compact_underlying_key(a);
    let kb = compact_underlying_key(b);
    !ka.is_empty() && ka == kb
}

/// Splits a cited metric key into `(canonical_symbol, metric_name)`, properly
/// handling dotted US share-class prefixes such as `BRK.B.spot_price` and
/// `brk.b.roic_5y_median` as well as dashed forms `BRK-B.spot_price` and
/// standard tickers `NVDA.spot_price`.
///
/// Returns `None` for bare metric names with no symbol prefix (e.g. `spot_price`).
pub fn split_cited_metric_key(key: &str) -> Option<(String, String)> {
    let trimmed = key.trim();
    if trimmed.is_empty() {
        return None;
    }

    // First check `<BASE>.<CLASS>.<metric>` (e.g. `BRK.B.spot_price`, `bf.b.pe_ratio`).
    if let Some((first, after_first)) = trimmed.split_once('.') {
        if let Some((second, metric)) = after_first.split_once('.') {
            let metric_clean = metric.trim();
            if !metric_clean.is_empty() {
                let candidate = format!("{first}.{second}");
                if let Some((root, class_ch)) = parse_us_share_class(&candidate) {
                    return Some((format!("{root}.{class_ch}"), metric_clean.to_string()));
                }
            }
        }
        let metric_clean = after_first.trim();
        let sym_clean = first.trim();
        if !sym_clean.is_empty() && !metric_clean.is_empty() {
            return Some((canonicalize_symbol(sym_clean), metric_clean.to_string()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_us_share_classes_and_preserves_standard_and_occ_symbols() {
        for (raw, expected_dot, expected_dash) in [
            ("BRK.B", "BRK.B", Some("BRK-B")),
            ("BRK-B", "BRK.B", Some("BRK-B")),
            ("brk-b", "BRK.B", Some("BRK-B")),
            ("brk.b", "BRK.B", Some("BRK-B")),
            ("BRK/B", "BRK.B", Some("BRK-B")),
            ("BRK-A", "BRK.A", Some("BRK-A")),
            ("BRK.A", "BRK.A", Some("BRK-A")),
            ("BF-B", "BF.B", Some("BF-B")),
            ("BF.B", "BF.B", Some("BF-B")),
            ("bf-a", "BF.A", Some("BF-A")),
            ("HEI-A", "HEI.A", Some("HEI-A")),
            ("LEN-B", "LEN.B", Some("LEN-B")),
            ("MOG-A", "MOG.A", Some("MOG-A")),
            ("MKC-V", "MKC.V", Some("MKC-V")),
            ("NVDA", "NVDA", None),
            ("SPY", "SPY", None),
            ("BTC-USD", "BTC-USD", None),
            ("AZN.L", "AZN.L", None),
            ("NVDA260619C00150000", "NVDA260619C00150000", None),
            ("BRKB260619C00450000", "BRKB260619C00450000", None),
        ] {
            assert_eq!(canonicalize_symbol(raw), expected_dot, "raw={raw}");
            assert_eq!(to_alpaca_symbol(raw), expected_dot, "alpaca raw={raw}");
            assert_eq!(
                to_dash_alias(raw).as_deref(),
                expected_dash,
                "dash raw={raw}"
            );
        }

        assert!(symbols_equal("BRK.B", "brk-b"));
        assert!(symbols_equal("BF-B", "bf.b"));
        assert!(!symbols_equal("BRK.A", "BRK.B"));
        assert_eq!(symbol_aliases("BRK-B"), vec!["BRK.B", "BRK-B"]);
        assert_eq!(symbol_aliases("NVDA"), vec!["NVDA"]);
    }

    #[test]
    fn splits_cited_metric_keys_for_dotted_and_dashed_share_classes() {
        assert_eq!(
            split_cited_metric_key("BRK.B.spot_price"),
            Some(("BRK.B".into(), "spot_price".into()))
        );
        assert_eq!(
            split_cited_metric_key("brk.b.roic_5y_median"),
            Some(("BRK.B".into(), "roic_5y_median".into()))
        );
        assert_eq!(
            split_cited_metric_key("BRK-B.spot_price"),
            Some(("BRK.B".into(), "spot_price".into()))
        );
        assert_eq!(
            split_cited_metric_key("bf.b.margin_of_safety_pct"),
            Some(("BF.B".into(), "margin_of_safety_pct".into()))
        );
        assert_eq!(
            split_cited_metric_key("BF-A.spot_price"),
            Some(("BF.A".into(), "spot_price".into()))
        );
        assert_eq!(
            split_cited_metric_key("nvda.spot_price"),
            Some(("NVDA".into(), "spot_price".into()))
        );
        assert_eq!(split_cited_metric_key("spot_price"), None);
    }

    #[test]
    fn normalizes_compact_us_share_class_underlyings_without_altering_canonicalize_symbol() {
        assert_eq!(canonicalize_symbol("BRK-B"), "BRK.B");
        assert_eq!(canonicalize_symbol("BRKB"), "BRKB");
        assert_eq!(canonicalize_occ_underlying_root("BRKB"), "BRK.B");
        assert_eq!(canonicalize_occ_underlying_root("BRKA"), "BRK.A");
        assert_eq!(canonicalize_occ_underlying_root("BFB"), "BF.B");
        assert_eq!(canonicalize_occ_underlying_root("BFA"), "BF.A");
        assert_eq!(canonicalize_occ_underlying_root("BRK-B"), "BRK.B");
        assert_eq!(canonicalize_occ_underlying_root("NVDA"), "NVDA");

        assert!(same_underlying("BRK.B", "BRKB"));
        assert!(same_underlying("BRK-B", "BRKB260619C00450000"));
        assert!(same_underlying("BRK.A", "BRKA260619P00600000"));
        assert!(same_underlying("BF.B", "BFB260619C00040000"));
        assert!(same_underlying("BF.A", "BFA"));
        assert!(same_underlying("HEI.A", "HEIA260619C00200000"));
        assert!(!same_underlying("BRK.A", "BRK.B"));
        assert!(!same_underlying("BRK.A", "BRKB260619C00450000"));
        assert!(!same_underlying("AZN.L", "AZNL"));
        assert!(!same_underlying("NVDA", "MSFT"));
    }
}
