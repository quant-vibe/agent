//! Deterministic text/Markdown renderer for descriptive paper performance diagnostics.
use serde_json::Value;
use std::fmt::Write;

fn sanitize_cell(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c == '|' || c == '`' || c.is_control() {
                ' '
            } else {
                c
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn fmt_pct(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{:+.2}%", n * 100.0),
        _ => "n/a".to_owned(),
    }
}

fn fmt_pct_already(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{n:+.2}%"),
        _ => "n/a".to_owned(),
    }
}

fn fmt_pp(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{:+.2} pp", n * 100.0),
        _ => "n/a".to_owned(),
    }
}

fn fmt_pp_already(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{n:+.2} pp"),
        _ => "n/a".to_owned(),
    }
}

fn fmt_dd(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{:.2}%", n * 100.0),
        _ => "n/a".to_owned(),
    }
}

fn fmt_dd_already(v: Option<f64>) -> String {
    match v {
        Some(n) if n.is_finite() => format!("{n:.2}%"),
        _ => "n/a".to_owned(),
    }
}

fn render_window_row(out: &mut String, label: &str, metrics: &Value) {
    let r = &metrics["returns"];
    let ex = &metrics["excess_over_spy"];
    let dd = &metrics["max_drawdown"];
    let _ = writeln!(
        out,
        "| {label} | {} | {} | {} | {} | {} | {} / {} / {} |",
        fmt_pct(r[0].as_f64()),
        fmt_pct(r[1].as_f64()),
        fmt_pct(r[2].as_f64()),
        fmt_pp(ex[0].as_f64()),
        fmt_pp(ex[1].as_f64()),
        fmt_dd(dd[0].as_f64()),
        fmt_dd(dd[1].as_f64()),
        fmt_dd(dd[2].as_f64()),
    );
}

pub fn render_text(report: &Value) -> String {
    let mut out = String::new();
    let status = sanitize_cell(report["status"].as_str().unwrap_or("unknown"));
    let approval = sanitize_cell(report["approval"].as_str().unwrap_or("unproven"));
    let promo = report["eligible_for_promotion"].as_bool().unwrap_or(false);

    let _ = writeln!(
        out,
        "# AI Trader Observed Paper Performance vs SPY (Paper Diagnostics)"
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "- Status: `{status}` | Approval: `{approval}` | Promotion allowed: `{promo}`"
    );

    if let Some(err) = report["study_error"].as_str() {
        let _ = writeln!(out, "- Study error: `{}`", sanitize_cell(err));
    }
    if let Some(err) = report["feed_error"].as_str() {
        let _ = writeln!(out, "- Feed error: `{}`", sanitize_cell(err));
    }
    if let Some(studies) = report["registered_studies"].as_object() {
        let s_assess = studies
            .get("short-term-alpha")
            .and_then(|v| v["assessment"].as_str())
            .unwrap_or("unknown");
        let l_assess = studies
            .get("long-term-player")
            .and_then(|v| v["assessment"].as_str())
            .unwrap_or("unknown");
        let _ = writeln!(
            out,
            "- Registered studies: short-term-alpha=`{}` | long-term-player=`{}`",
            sanitize_cell(s_assess),
            sanitize_cell(l_assess)
        );
    }

    let obs = &report["observations"];
    if !obs.is_object() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "No validated paper observations available in this report."
        );
        return out;
    }

    let mode = sanitize_cell(obs["source_mode"].as_str().unwrap_or("unknown"));
    let origin = sanitize_cell(obs["source_origin"].as_str().unwrap_or("unknown"));
    let as_of = sanitize_cell(obs["as_of"].as_str().unwrap_or("unknown"));
    let captured_at = sanitize_cell(obs["captured_at_utc"].as_str().unwrap_or("unknown"));
    let spy_capture = sanitize_cell(obs["spy_capture"].as_str().unwrap_or("unknown"));
    let matched = obs["matched_intervals"].as_u64().unwrap_or(0);
    let total_sessions = obs["sessions"].as_array().map_or(0, Vec::len);
    let latest_matched = obs["latest_matched"].as_bool().unwrap_or(false);
    let history_days = obs["history_days_requested"].as_u64().unwrap_or(0);

    let _ = writeln!(
        out,
        "- Source mode: `{mode}` | Origin: `{origin}` | Window days: `{history_days}` | Captured: `{captured_at}`"
    );
    let _ = writeln!(
        out,
        "- As-of session: `{as_of}` | Latest matched: `{latest_matched}` | Joint matched intervals: `{matched}` across `{total_sessions}` completed sessions"
    );
    let _ = writeln!(out, "- SPY vintage (split+dividend): `{spy_capture}`");
    if let Some(manifest) = obs["inputs_manifest_sha256"].as_str() {
        let _ = writeln!(
            out,
            "- Snapshot inputs.sha256: `{}`",
            sanitize_cell(manifest)
        );
    }
    if let Some(hashes) = obs["source_sha256"].as_array() {
        let joined: Vec<String> = hashes
            .iter()
            .filter_map(|v| v.as_str())
            .map(sanitize_cell)
            .collect();
        if !joined.is_empty() {
            let _ = writeln!(
                out,
                "- Raw source SHA-256 (short, long, SPY): {}",
                joined.join(", ")
            );
        }
    }

    let mut perf_rows = String::new();
    let longest_obj = obs["longest_contiguous"].as_object();
    let tail_obj = obs["contiguous_tail"].as_object();

    if let Some(longest) = longest_obj {
        let anchor = sanitize_cell(
            longest
                .get("anchor_session")
                .and_then(|v| v.as_str())
                .unwrap_or("?"),
        );
        let start = sanitize_cell(
            longest
                .get("start_session")
                .and_then(|v| v.as_str())
                .unwrap_or("?"),
        );
        let end = sanitize_cell(
            longest
                .get("end_session")
                .and_then(|v| v.as_str())
                .unwrap_or("?"),
        );
        let n = longest
            .get("intervals")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let label = format!("Longest contiguous ({n} sessions: anchor {anchor}, {start} -> {end})");
        render_window_row(&mut perf_rows, &label, &obs["longest_contiguous"]);
    }

    if let Some(tail) = tail_obj {
        let same_as_longest = longest_obj.is_some_and(|l| {
            l.get("start_session") == tail.get("start_session")
                && l.get("end_session") == tail.get("end_session")
                && l.get("intervals") == tail.get("intervals")
        });
        if !same_as_longest {
            let anchor = sanitize_cell(
                tail.get("anchor_session")
                    .and_then(|v| v.as_str())
                    .unwrap_or("?"),
            );
            let start = sanitize_cell(
                tail.get("start_session")
                    .and_then(|v| v.as_str())
                    .unwrap_or("?"),
            );
            let end = sanitize_cell(
                tail.get("end_session")
                    .and_then(|v| v.as_str())
                    .unwrap_or("?"),
            );
            let n = tail.get("intervals").and_then(|v| v.as_u64()).unwrap_or(0);
            let label =
                format!("Contiguous tail ({n} sessions: anchor {anchor}, {start} -> {end})");
            render_window_row(&mut perf_rows, &label, &obs["contiguous_tail"]);
        }
    }

    for key in ["1", "5", "21", "63", "252"] {
        if obs["windows"][key].is_object() {
            let label = format!("Trailing {key} sessions");
            render_window_row(&mut perf_rows, &label, &obs["windows"][key]);
        } else if let Some(lc) = obs["last_complete"][key].as_object() {
            let end = sanitize_cell(lc.get("end").and_then(|v| v.as_str()).unwrap_or("?"));
            let label = format!("Last complete {key} sessions (ended {end})");
            render_window_row(&mut perf_rows, &label, &lc["metrics"]);
        }
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "## Joint Rolling & Contiguous Performance vs SPY");
    let _ = writeln!(out);
    if perf_rows.is_empty() {
        let _ = writeln!(
            out,
            "No jointly matched intervals in this observation window."
        );
    } else {
        let _ = writeln!(
            out,
            "| Window | short-term-alpha | long-term-player | SPY | Short vs SPY | Long vs SPY | Max DD (S / L / SPY) |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
        out.push_str(&perf_rows);
    }

    if let Some(desks) = obs["longest_contiguous"]["desks"].as_array() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "## Desk Breakdown & Losing Periods (Longest Joint Contiguous Run)"
        );
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Desk | Return | Excess vs SPY | Max DD (SPY DD) | DD Guard | Win/Loss/Tie | Worst Day vs SPY | Worst 5-Session vs SPY |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---|---:|---:|---:|");
        for d in desks {
            let name = sanitize_cell(d["desk"].as_str().unwrap_or("?"));
            let dd_ok = d["respects_drawdown_guard_descriptive"]
                .as_bool()
                .unwrap_or(false);
            let w = d["winning_sessions_vs_spy"].as_u64().unwrap_or(0);
            let l = d["losing_sessions_vs_spy"].as_u64().unwrap_or(0);
            let t = d["tied_sessions_vs_spy"].as_u64().unwrap_or(0);
            let worst_day = match (
                d["worst_session_excess_pct_pts"].as_f64(),
                d["worst_session_date"].as_str(),
            ) {
                (Some(v), Some(dt)) => {
                    format!("{} ({})", fmt_pp_already(Some(v)), sanitize_cell(dt))
                }
                _ => "n/a".to_owned(),
            };
            let worst_5 = match (
                d["worst_5_session_excess_pct_pts"].as_f64(),
                d["worst_5_session_end_date"].as_str(),
            ) {
                (Some(v), Some(dt)) => {
                    format!("{} (end {})", fmt_pp_already(Some(v)), sanitize_cell(dt))
                }
                _ => "n/a".to_owned(),
            };
            let _ = writeln!(
                out,
                "| `{name}` | {} | {} | {} ({}) | {dd_ok} | {w}/{l}/{t} | {worst_day} | {worst_5} |",
                fmt_pct_already(d["return_pct"].as_f64()),
                fmt_pp_already(d["excess_over_spy_pct_pts"].as_f64()),
                fmt_dd_already(d["max_drawdown_pct"].as_f64()),
                fmt_dd_already(d["spy_max_drawdown_pct"].as_f64()),
            );
        }
    }

    if let Some(gates) = obs["horizon_gates"].as_array() {
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "## Independent Horizon Sample Gates (Promotion Always Blocked Here)"
        );
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Desk | Independent Contiguous Sessions | Required | Calendar Days | Required | Min Sample Met | Promotion Eligible |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|---:|---|---|");
        for g in gates {
            let _ = writeln!(
                out,
                "| `{}` | {} | {} | {} | {} | {} | {} |",
                sanitize_cell(g["desk"].as_str().unwrap_or("?")),
                g["observed_contiguous_intervals"].as_u64().unwrap_or(0),
                g["min_sessions_required"].as_u64().unwrap_or(0),
                g["observed_calendar_span_days"].as_i64().unwrap_or(0),
                g["min_calendar_days_required"].as_i64().unwrap_or(0),
                g["meets_minimum_sample"].as_bool().unwrap_or(false),
                g["eligible_for_promotion"].as_bool().unwrap_or(false),
            );
        }
    }

    if let Some(quality) = obs["quality"].as_array() {
        let _ = writeln!(out);
        let _ = writeln!(out, "## Data-Quality & Fill Audit");
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Desk | Profile / Runs / Local Ver | Bad Acct (Full Curve) | Cash Flows / Capital Levels | Fills (Non-Verified / Inspected / Total) | Gaps / Max Lag (s) | SPY Px Mismatches (Compared) |"
        );
        let _ = writeln!(out, "|---|---|---:|---|---:|---:|---:|");
        for q in quality {
            let run_vers: Vec<String> = q["recent_run_versions"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str())
                        .map(sanitize_cell)
                        .collect()
                })
                .unwrap_or_default();
            let run_ver_str = if run_vers.is_empty() {
                "none".to_owned()
            } else {
                run_vers.join(",")
            };
            let lag_str = q["max_mark_lag_seconds"]
                .as_i64()
                .map(|v| v.to_string())
                .unwrap_or_else(|| "n/a".to_owned());
            let _ = writeln!(
                out,
                "| `{}` | {} / {} / {} | {} | {} / {} | {} / {} / {} | {} / {} | {} ({}) |",
                sanitize_cell(q["desk"].as_str().unwrap_or("?")),
                sanitize_cell(q["active_template_version"].as_str().unwrap_or("?")),
                run_ver_str,
                sanitize_cell(q["local_bundled_version"].as_str().unwrap_or("?")),
                q["accounting_inconsistent_snapshots"].as_u64().unwrap_or(0),
                q["nonzero_cash_flow_snapshots"].as_u64().unwrap_or(0),
                q["distinct_funded_capital_levels"].as_u64().unwrap_or(0),
                q["non_verified_fills_in_sample"].as_u64().unwrap_or(0),
                q["recent_fills_inspected"].as_u64().unwrap_or(0),
                q["total_fills_count"].as_u64().unwrap_or(0),
                q["gap_sessions"].as_u64().unwrap_or(0),
                lag_str,
                q["benchmark_price_mismatches"].as_u64().unwrap_or(0),
                q["benchmark_price_compared_marks"].as_u64().unwrap_or(0),
            );
        }
    }

    if let Some(samples) = obs["recent_samples"].as_array() {
        let order = obs["order"].as_array();
        let _ = writeln!(out);
        let _ = writeln!(out, "## Recent Run Token Coverage (Non-Additive Samples)");
        let _ = writeln!(out);
        let _ = writeln!(
            out,
            "| Desk | Recent Runs | Runs With Both Token Counts | Known Tokens In Sample |"
        );
        let _ = writeln!(out, "|---|---:|---:|---:|");
        for (idx, sample) in samples.iter().enumerate() {
            let desk_name = order
                .and_then(|o| o.get(idx))
                .and_then(|v| v.as_str())
                .map(sanitize_cell)
                .unwrap_or_else(|| format!("desk-{idx}"));
            let known_tokens = sample["known_tokens_in_sample"]
                .as_u64()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unknown".to_owned());
            let _ = writeln!(
                out,
                "| `{desk_name}` | {} | {} | {known_tokens} |",
                sample["recent_runs"].as_u64().unwrap_or(0),
                sample["runs_with_both_token_counts"].as_u64().unwrap_or(0),
            );
        }
    }

    if let Some(sessions) = obs["sessions"].as_array() {
        let mut gap_lines = Vec::new();
        for row in sessions {
            let session = sanitize_cell(row["session"].as_str().unwrap_or("?"));
            let mut parts = Vec::new();
            for desk in ["short-term-alpha", "long-term-player"] {
                if let Some(g) = row[desk]["gap"].as_str() {
                    parts.push(format!("{desk}: {}", sanitize_cell(g)));
                }
            }
            if row["spy_close"].is_null() {
                parts.push("SPY: missing bar".to_owned());
            }
            if let Some(g) = row["gap"].as_str() {
                parts.push(format!("interval: {}", sanitize_cell(g)));
            }
            if !parts.is_empty() {
                gap_lines.push(format!("- `{session}`: {}", parts.join("; ")));
            }
        }
        if !gap_lines.is_empty() {
            let _ = writeln!(out);
            let _ = writeln!(out, "## Session Gaps Detected");
            for line in gap_lines.iter().rev().take(12).rev() {
                let _ = writeln!(out, "{line}");
            }
            if gap_lines.len() > 12 {
                let _ = writeln!(
                    out,
                    "- *(showing latest 12 of {} sessions with gaps; inspect `--json` for full list)*",
                    gap_lines.len()
                );
            }
        }
    }

    if let Some(caveats) = obs["caveats"].as_array() {
        let _ = writeln!(out);
        let _ = writeln!(out, "## Caveats & Limitations");
        for c in caveats.iter().filter_map(|v| v.as_str()) {
            let _ = writeln!(out, "- `{}`", sanitize_cell(c));
        }
    }

    out
}
