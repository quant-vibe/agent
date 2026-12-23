//! Pure deterministic compounding, drawdown, contiguous-run, and losing-period metrics.
use super::observations::DESKS;
use chrono::NaiveDate;
use quant_agent::benchmark::{
    MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS, NET_RETURN_CONSISTENCY_TOL, RUIN_DRAWDOWN_PCT,
};
use serde_json::{json, Value};

pub(crate) type RunSpan = (usize, usize);

pub(crate) fn summarize(rows: &[Value], n: usize) -> Option<Value> {
    if n == 0 {
        return None;
    }
    let slice = rows.get(rows.len().checked_sub(n)?..)?;
    let mut growth = [1.0_f64; 3];
    let mut peaks = growth;
    let mut drawdowns = [0.0_f64; 3];
    for row in slice {
        for i in 0..3 {
            let r = row["returns"][i].as_f64()?;
            if !r.is_finite() || r <= -1.0 {
                return None;
            }
            growth[i] *= 1.0 + r;
            if !growth[i].is_finite() || growth[i] <= 0.0 {
                return None;
            }
            peaks[i] = peaks[i].max(growth[i]);
            let dd = 1.0 - growth[i] / peaks[i];
            if !dd.is_finite() {
                return None;
            }
            drawdowns[i] = drawdowns[i].max(dd);
        }
    }
    let excess = [growth[0] - growth[2], growth[1] - growth[2]];
    if !excess[0].is_finite() || !excess[1].is_finite() {
        return None;
    }
    Some(json!({
        "returns": growth.map(|g| g - 1.0),
        "max_drawdown": drawdowns,
        "excess_over_spy": excess,
    }))
}

pub(crate) fn summarize_desk_metrics(
    desk_name: &str,
    dates: &[NaiveDate],
    desk_rets: &[f64],
    spy_rets: &[f64],
) -> Option<Value> {
    let n = dates.len();
    if n == 0 || desk_rets.len() != n || spy_rets.len() != n {
        return None;
    }
    let mut g_desk = 1.0_f64;
    let mut g_spy = 1.0_f64;
    let mut peak_desk = 1.0_f64;
    let mut peak_spy = 1.0_f64;
    let mut dd_desk = 0.0_f64;
    let mut dd_spy = 0.0_f64;
    let mut wins = 0usize;
    let mut losses = 0usize;
    let mut ties = 0usize;
    let mut worst_day: Option<(f64, String)> = None;
    let mut best_day: Option<(f64, String)> = None;

    for i in 0..n {
        let rd = desk_rets[i];
        let rs = spy_rets[i];
        if !rd.is_finite() || rd <= -1.0 || !rs.is_finite() || rs <= -1.0 {
            return None;
        }
        g_desk *= 1.0 + rd;
        g_spy *= 1.0 + rs;
        if !g_desk.is_finite() || g_desk <= 0.0 || !g_spy.is_finite() || g_spy <= 0.0 {
            return None;
        }
        peak_desk = peak_desk.max(g_desk);
        peak_spy = peak_spy.max(g_spy);
        let cur_dd_desk = 1.0 - g_desk / peak_desk;
        let cur_dd_spy = 1.0 - g_spy / peak_spy;
        if !cur_dd_desk.is_finite() || !cur_dd_spy.is_finite() {
            return None;
        }
        dd_desk = dd_desk.max(cur_dd_desk);
        dd_spy = dd_spy.max(cur_dd_spy);

        let diff = rd - rs;
        if diff > NET_RETURN_CONSISTENCY_TOL {
            wins += 1;
        } else if diff < -NET_RETURN_CONSISTENCY_TOL {
            losses += 1;
        } else {
            ties += 1;
        }
        let diff_pp = diff * 100.0;
        let day_str = dates[i].to_string();
        if worst_day.as_ref().is_none_or(|(w, _)| diff_pp < *w) {
            worst_day = Some((diff_pp, day_str.clone()));
        }
        if best_day.as_ref().is_none_or(|(b, _)| diff_pp > *b) {
            best_day = Some((diff_pp, day_str));
        }
    }

    let mut worst_5d: Option<(f64, String)> = None;
    if n >= 5 {
        for (end, end_date) in dates.iter().enumerate().skip(4) {
            let mut gd5 = 1.0_f64;
            let mut gs5 = 1.0_f64;
            for k in (end - 4)..=end {
                gd5 *= 1.0 + desk_rets[k];
                gs5 *= 1.0 + spy_rets[k];
            }
            if gd5.is_finite() && gs5.is_finite() {
                let ex_pp = (gd5 - gs5) * 100.0;
                if worst_5d.as_ref().is_none_or(|(w, _)| ex_pp < *w) {
                    worst_5d = Some((ex_pp, end_date.to_string()));
                }
            }
        }
    }

    let ret_pct = (g_desk - 1.0) * 100.0;
    let spy_pct = (g_spy - 1.0) * 100.0;
    let excess_pp = (g_desk - g_spy) * 100.0;
    if !ret_pct.is_finite() || !spy_pct.is_finite() || !excess_pp.is_finite() {
        return None;
    }
    let dd_pct = dd_desk * 100.0;
    let spy_dd_pct = dd_spy * 100.0;
    let dd_guard =
        dd_pct < RUIN_DRAWDOWN_PCT && dd_pct <= spy_dd_pct + MAX_DRAWDOWN_EXCESS_OVER_SPY_PCT_PTS;
    Some(json!({
        "desk": desk_name,
        "return_pct": ret_pct,
        "spy_return_pct": spy_pct,
        "excess_over_spy_pct_pts": excess_pp,
        "max_drawdown_pct": dd_pct,
        "spy_max_drawdown_pct": spy_dd_pct,
        "respects_drawdown_guard_descriptive": dd_guard,
        "winning_sessions_vs_spy": wins,
        "losing_sessions_vs_spy": losses,
        "tied_sessions_vs_spy": ties,
        "worst_session_excess_pct_pts": worst_day.as_ref().map(|(v, _)| *v),
        "worst_session_date": worst_day.as_ref().map(|(_, d)| d.clone()),
        "best_session_excess_pct_pts": best_day.as_ref().map(|(v, _)| *v),
        "best_session_date": best_day.as_ref().map(|(_, d)| d.clone()),
        "worst_5_session_excess_pct_pts": worst_5d.as_ref().map(|(v, _)| *v),
        "worst_5_session_end_date": worst_5d.as_ref().map(|(_, d)| d.clone()),
    }))
}

pub(crate) fn summarize_contiguous_range(
    rows: &[Value],
    start_idx: usize,
    end_idx: usize,
) -> Option<Value> {
    if start_idx == 0 || start_idx > end_idx || end_idx >= rows.len() {
        return None;
    }
    let n = end_idx - start_idx + 1;
    let base_metrics = summarize(&rows[..=end_idx], n)?;
    let anchor_session: NaiveDate = rows[start_idx - 1]["session"].as_str()?.parse().ok()?;
    let start_session: NaiveDate = rows[start_idx]["session"].as_str()?.parse().ok()?;
    let end_session: NaiveDate = rows[end_idx]["session"].as_str()?.parse().ok()?;
    // Align calendar_span_days with src/benchmark.rs (first return session through last return session).
    let calendar_span_days = (end_session - start_session).num_days();

    let mut dates = Vec::with_capacity(n);
    let mut spy_rets = Vec::with_capacity(n);
    let mut short_rets = Vec::with_capacity(n);
    let mut long_rets = Vec::with_capacity(n);
    for row in &rows[start_idx..=end_idx] {
        dates.push(row["session"].as_str()?.parse::<NaiveDate>().ok()?);
        short_rets.push(row["returns"][0].as_f64()?);
        long_rets.push(row["returns"][1].as_f64()?);
        spy_rets.push(row["returns"][2].as_f64()?);
    }

    let desk_details = vec![
        summarize_desk_metrics(DESKS[0], &dates, &short_rets, &spy_rets)?,
        summarize_desk_metrics(DESKS[1], &dates, &long_rets, &spy_rets)?,
    ];

    Some(json!({
        "anchor_session": anchor_session,
        "start_session": start_session,
        "end_session": end_session,
        "intervals": n,
        "calendar_span_days": calendar_span_days,
        "returns": base_metrics["returns"],
        "max_drawdown": base_metrics["max_drawdown"],
        "excess_over_spy": base_metrics["excess_over_spy"],
        "desks": desk_details,
    }))
}

/// Finds the trailing contiguous run and the longest contiguous run of matched intervals.
/// On equal-length ties, explicitly prefers the more recent run (`len >= best_len`).
pub(crate) fn find_contiguous_runs<T, F>(
    items: &[T],
    is_matched: F,
) -> (Option<RunSpan>, Option<RunSpan>)
where
    F: Fn(&T) -> bool,
{
    let mut longest: Option<RunSpan> = None;
    let mut run_start: Option<usize> = None;
    for (idx, item) in items.iter().enumerate() {
        if is_matched(item) {
            if run_start.is_none() {
                run_start = Some(idx);
            }
        } else if let Some(start) = run_start.take() {
            let end = idx - 1;
            let len = end - start + 1;
            let replace = match longest {
                None => true,
                Some((ls, le)) => {
                    let best_len = le - ls + 1;
                    len >= best_len
                }
            };
            if replace {
                longest = Some((start, end));
            }
        }
    }
    let tail = if let Some(start) = run_start {
        let end = items.len() - 1;
        let len = end - start + 1;
        let replace = match longest {
            None => true,
            Some((ls, le)) => {
                let best_len = le - ls + 1;
                len >= best_len
            }
        };
        if replace {
            longest = Some((start, end));
        }
        Some((start, end))
    } else {
        None
    };
    (tail, longest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archived_paper_returns_compound_and_never_cross_missing_sessions() {
        let mut rows: Vec<_> =
            include_str!("../../docs/evidence/2026-12-21/paper-observations.csv")
                .lines()
                .skip(2)
                .map(|line| {
                    let values: Vec<_> = line
                        .split(',')
                        .skip(1)
                        .take(3)
                        .map(|n| n.parse::<f64>().unwrap() / 100.)
                        .collect();
                    json!({"returns":values})
                })
                .collect();
        let all = summarize(&rows, 8).unwrap();
        for (i, expected) in [-0.03891, -0.00574, -0.00277].into_iter().enumerate() {
            assert!((all["returns"][i].as_f64().unwrap() - expected).abs() < 0.00001);
        }
        let five = summarize(&rows, 5).unwrap();
        assert!((five["max_drawdown"][0].as_f64().unwrap() - 0.03398209646186334).abs() < 1e-10);
        assert!(summarize(&rows, 21).is_none());
        rows.remove(6);
        rows.insert(6, Value::Null);
        assert!(summarize(&rows, 5).is_none());
        assert!(summarize(&rows, 1).is_some());
    }

    #[test]
    fn contiguous_runs_prefer_most_recent_on_equal_length_tie() {
        let items = [false, true, true, false, true, true, false];
        let (tail, longest) = find_contiguous_runs(&items, |x| *x);
        assert_eq!(tail, None);
        assert_eq!(longest, Some((4, 5)));

        let items_tail = [false, true, true, false, true, true];
        let (tail, longest) = find_contiguous_runs(&items_tail, |x| *x);
        assert_eq!(tail, Some((4, 5)));
        assert_eq!(longest, Some((4, 5)));

        let items_earlier_longer = [false, true, true, true, false, true, true];
        let (tail, longest) = find_contiguous_runs(&items_earlier_longer, |x| *x);
        assert_eq!(tail, Some((5, 6)));
        assert_eq!(longest, Some((1, 3)));
    }

    #[test]
    fn summarize_rejects_overflow_underflow_and_non_finite_returns() {
        let rows_underflow = [json!({"returns": [-1.0, 0.01, 0.01]})];
        assert!(summarize(&rows_underflow, 1).is_none());

        let rows_huge = [
            json!({"returns": [1e200, 0.0, 0.0]}),
            json!({"returns": [1e200, 0.0, 0.0]}),
        ];
        assert!(summarize(&rows_huge, 2).is_none());
    }
}
