//! Causal Strategy Walk-Forward Benchmark & Controlled-MCP Dataset Pack Builder.
//!
//! Designed so any developer or coding agent can:
//! 1. Run a strictly causal (`close t -> open t+1`, adverse gap-through stops, 1x & 2x
//!    explicit transaction costs, 21-day block bootstrap) paired walk-forward comparing an
//!    incumbent strategy against a candidate strategy and `SPY`, emitting exact
//!    `quant-agent benchmark --input` JSON files (`walk-forward`).
//! 2. Build an immutable, `inputs.sha256`-checksummed `controlled-mcp-dataset-v1` pack from
//!    any directory of daily OHLCV JSON bar exports so `scripts/run-controlled-ai-benchmark.sh`
//!    can run real-AI paired trials immediately (`build-dataset`).
//!
//! Strictly offline and read-only on inputs: zero network calls, zero LLM calls, and zero
//! auto-promotion (`approval: "unproven"`, `eligible_for_promotion: false`).

use anyhow::{ensure, Context, Result};
use chrono::{Duration, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use clap::{Args, Parser, Subcommand};
use quant_agent::benchmark::{
    BenchmarkInput, BenchmarkReturnBasis, EvaluationMode, SpySession, TraderSeriesInput,
    TraderSession,
};
use quant_agent::decimal::{DecimalValue, FixedDecimal};
use quant_agent::permission::{is_xnys_trading_day, xnys_early_close_time_et};
use quant_agent::symbols::canonicalize_symbol;
use quant_agent::wire::GroundTruthPackProto;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "strategy_benchmark",
    about = "Causal walk-forward strategy benchmark and controlled-mcp-dataset-v1 pack builder"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a strictly causal paired Incumbent vs Candidate vs SPY walk-forward on OHLCV JSON bars.
    WalkForward(WalkForwardArgs),
    /// Build a checksummed `controlled-mcp-dataset-v1` pack from OHLCV JSON bars for `ai_benchmark`.
    BuildDataset(BuildDatasetArgs),
}

#[derive(Args)]
struct WalkForwardArgs {
    /// Directory containing `<SYMBOL>.json` daily OHLCV files (must include `SPY.json`).
    #[arg(long = "bars-dir")]
    bars_dir: PathBuf,
    /// Optional trader slug for emitted `quant-agent benchmark` inputs.
    #[arg(long = "trader-id", default_value = "system-short-term-alpha")]
    trader_id: String,
    /// Candidate max equity slots.
    #[arg(long, default_value_t = 6)]
    slots: usize,
    /// Candidate target single-position weight fraction (e.g. 0.15 = 15%).
    #[arg(long = "weight-pct", default_value_t = 0.15)]
    weight_pct: f64,
    /// Candidate stop-loss fraction below entry (e.g. 0.08 = -8%).
    #[arg(long = "stop-loss-pct", default_value_t = 0.08)]
    stop_loss_pct: f64,
    /// Candidate take-profit fraction above entry (e.g. 0.18 = +18%).
    #[arg(long = "take-profit-pct", default_value_t = 0.18)]
    take_profit_pct: f64,
    /// Enable dual-filter BullExpansion SPY core ballast for idle cash above 15% reserve.
    #[arg(long = "spy-ballast", default_value_t = true, action = clap::ArgAction::Set)]
    spy_ballast: bool,
    /// Consecutive realized losses on a symbol before enforcing a 1-session cooldown (0 disables).
    #[arg(long = "loss-cooldown-losses", default_value_t = 2)]
    loss_cooldown_losses: u32,
    /// One-side transaction friction in basis points (2x stress uses 2 * cost_bps).
    #[arg(long = "cost-bps", default_value_t = 10.0)]
    cost_bps: f64,
    /// Number of 21-session block bootstrap resamples for significance testing.
    #[arg(long = "bootstrap-reps", default_value_t = 1000)]
    bootstrap_reps: usize,
    /// Optional fresh output directory for `summary.json` and `benchmark-input-*.json`.
    #[arg(long = "out-dir")]
    out_dir: Option<PathBuf>,
    /// Emit machine-readable JSON to stdout.
    #[arg(long, default_value_t = false)]
    json: bool,
}

#[derive(Args)]
struct BuildDatasetArgs {
    /// Directory containing `<SYMBOL>.json` daily OHLCV files (must include `SPY.json`).
    #[arg(long = "bars-dir")]
    bars_dir: PathBuf,
    /// Output directory for the checksummed `controlled-mcp-dataset-v1` pack (must not exist yet).
    #[arg(long = "out-dir")]
    out_dir: PathBuf,
    /// Clean opaque dataset identifier (ASCII alphanumerics, `-`, `_`).
    #[arg(long = "dataset-id", default_value = "local-ohlcv-pack-v1")]
    dataset_id: String,
    /// Optional start evaluated session date (`YYYY-MM-DD`). Defaults to earliest date after 20-bar warmup.
    #[arg(long = "start-date")]
    start_date: Option<String>,
    /// Optional end evaluated session date (`YYYY-MM-DD`). Defaults to latest common session.
    #[arg(long = "end-date")]
    end_date: Option<String>,
    /// Maximum number of evaluated sessions (counted backwards from end-date if specified).
    #[arg(long = "max-sessions")]
    max_sessions: Option<usize>,
    /// Commission bps per side.
    #[arg(long = "commission-bps", default_value_t = 1.0)]
    commission_bps: f64,
    /// Half-spread bps per side.
    #[arg(long = "half-spread-bps", default_value_t = 4.0)]
    half_spread_bps: f64,
    /// Slippage bps per side.
    #[arg(long = "slippage-bps", default_value_t = 5.0)]
    slippage_bps: f64,
    /// Source identifier recorded in `manifest.json`.
    #[arg(long = "source-id", default_value = "local-ohlcv-bars")]
    source_id: String,
    /// Emit JSON summary to stdout.
    #[arg(long, default_value_t = false)]
    json: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct RawBar {
    date: String,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    #[serde(default)]
    volume: f64,
}

#[derive(Debug, Deserialize)]
struct WrappedBars {
    bars: Vec<RawBar>,
}

#[derive(Debug, Clone)]
struct Bar {
    date: NaiveDate,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
}

#[derive(Debug, Clone, Copy)]
struct StrategyParams {
    slots: usize,
    weight_pct: f64,
    stop_loss_pct: f64,
    take_profit_pct: f64,
    spy_ballast: bool,
    loss_cooldown_losses: u32,
}

#[derive(Debug, Clone)]
struct Position {
    shares: f64,
    entry_price: f64,
    stop_price: f64,
    target_price: f64,
    is_ballast: bool,
}

#[derive(Debug, Clone, Serialize)]
struct ArmMetrics {
    cumulative_return_pct: f64,
    cagr_pct: f64,
    sharpe: f64,
    sortino: f64,
    max_drawdown_pct: f64,
    calmar: f64,
    win_rate_pct: f64,
    profit_factor: f64,
    closed_trades: usize,
    total_friction_pct_pts: f64,
}

#[derive(Debug, Clone)]
struct SimOutcome {
    metrics: ArmMetrics,
    daily_gross: Vec<f64>,
    daily_friction: Vec<f64>,
    daily_net: Vec<f64>,
}

#[derive(Debug, Clone, Serialize)]
struct BootstrapSummary {
    reps: usize,
    block_sessions: usize,
    ann_return_diff_1x_ci95_pct: [f64; 2],
    prob_candidate_beats_incumbent_1x: f64,
    ann_return_diff_2x_ci95_pct: [f64; 2],
    prob_candidate_beats_incumbent_2x: f64,
}

fn load_bars_dir(dir: &Path) -> Result<BTreeMap<String, Vec<Bar>>> {
    ensure!(dir.is_dir(), "bars directory not found: {}", dir.display());
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .context("invalid filename")?;
        let sym = canonicalize_symbol(stem);
        if sym.is_empty() {
            continue;
        }
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("reading bar file {}", path.display()))?;
        let parsed: Vec<RawBar> = if let Ok(v) = serde_json::from_str::<Vec<RawBar>>(&raw) {
            v
        } else {
            serde_json::from_str::<WrappedBars>(&raw)
                .with_context(|| format!("parsing OHLCV JSON {}", path.display()))?
                .bars
        };
        let mut by_date = BTreeMap::new();
        for rb in parsed {
            let date_str = rb.date.trim().get(..10).unwrap_or(rb.date.trim());
            let Ok(d) = NaiveDate::parse_from_str(date_str, "%Y-%m-%d") else {
                continue;
            };
            if !is_xnys_trading_day(d) {
                continue;
            }
            if !(rb.open.is_finite()
                && rb.high.is_finite()
                && rb.low.is_finite()
                && rb.close.is_finite()
                && rb.open > 0.0
                && rb.low > 0.0
                && rb.close > 0.0)
            {
                continue;
            }
            let high = rb.high.max(rb.open.max(rb.close));
            let low = rb.low.min(rb.open.min(rb.close));
            by_date.insert(
                d,
                Bar {
                    date: d,
                    open: rb.open,
                    high,
                    low,
                    close: rb.close,
                    volume: rb.volume.max(0.0),
                },
            );
        }
        if !by_date.is_empty() {
            out.insert(sym, by_date.into_values().collect());
        }
    }
    ensure!(
        out.contains_key("SPY"),
        "bars directory {} must include SPY.json",
        dir.display()
    );
    ensure!(
        out.len() >= 2,
        "bars directory {} must contain SPY plus at least one tradeable symbol",
        dir.display()
    );
    Ok(out)
}

fn sma(closes: &[f64], end: usize, period: usize) -> Option<f64> {
    if end + 1 < period || period == 0 {
        return None;
    }
    let start = end + 1 - period;
    let sum: f64 = closes[start..=end].iter().sum();
    Some(sum / period as f64)
}

fn rsi14(closes: &[f64], end: usize) -> Option<f64> {
    if end < 14 {
        return None;
    }
    let mut gains = 0.0;
    let mut losses = 0.0;
    for i in (end - 13)..=end {
        let diff = closes[i] - closes[i - 1];
        if diff >= 0.0 {
            gains += diff;
        } else {
            losses -= diff;
        }
    }
    let avg_g = gains / 14.0;
    let avg_l = losses / 14.0;
    if avg_l <= 1e-12 {
        return Some(100.0);
    }
    let rs = avg_g / avg_l;
    Some(100.0 - 100.0 / (1.0 + rs))
}

fn realized_vol_20(closes: &[f64], end: usize) -> Option<f64> {
    if end < 20 {
        return None;
    }
    let mut rets = Vec::with_capacity(20);
    for i in (end - 19)..=end {
        rets.push(closes[i] / closes[i - 1] - 1.0);
    }
    let mean = rets.iter().sum::<f64>() / rets.len() as f64;
    let var = rets.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (rets.len() as f64 - 1.0);
    Some(var.sqrt() * 252.0_f64.sqrt())
}

fn compute_metrics(
    daily_net: &[f64],
    daily_friction: &[f64],
    closed_pnls: &[f64],
) -> ArmMetrics {
    let n = daily_net.len().max(1);
    let mut eq = 1.0_f64;
    let mut peak = 1.0_f64;
    let mut max_dd = 0.0_f64;
    for &r in daily_net {
        eq *= 1.0 + r;
        if eq > peak {
            peak = eq;
        }
        let dd = (peak - eq) / peak;
        if dd > max_dd {
            max_dd = dd;
        }
    }
    let cum_ret = eq - 1.0;
    let years = n as f64 / 252.0;
    let cagr = if years > 0.0 && eq > 0.0 {
        eq.powf(1.0 / years) - 1.0
    } else {
        0.0
    };
    let mean = daily_net.iter().sum::<f64>() / n as f64;
    let var = if n > 1 {
        daily_net.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n as f64 - 1.0)
    } else {
        0.0
    };
    let std = var.sqrt();
    let sharpe = if std > 1e-12 {
        (mean / std) * 252.0_f64.sqrt()
    } else {
        0.0
    };
    let down_var = daily_net
        .iter()
        .map(|&r| if r < 0.0 { r * r } else { 0.0 })
        .sum::<f64>()
        / n as f64;
    let down_std = down_var.sqrt();
    let sortino = if down_std > 1e-12 {
        (mean / down_std) * 252.0_f64.sqrt()
    } else {
        0.0
    };
    let calmar = if max_dd > 1e-9 { cagr / max_dd } else { 0.0 };
    let wins: Vec<f64> = closed_pnls.iter().copied().filter(|&p| p > 0.0).collect();
    let losses: Vec<f64> = closed_pnls.iter().copied().filter(|&p| p <= 0.0).collect();
    let win_rate = if closed_pnls.is_empty() {
        0.0
    } else {
        wins.len() as f64 / closed_pnls.len() as f64 * 100.0
    };
    let gross_win: f64 = wins.iter().sum();
    let gross_loss: f64 = losses.iter().map(|x| x.abs()).sum();
    let profit_factor = if gross_loss > 1e-9 {
        gross_win / gross_loss
    } else if gross_win > 0.0 {
        99.99
    } else {
        0.0
    };
    let total_friction_pct_pts = daily_friction.iter().sum::<f64>() * 100.0;
    ArmMetrics {
        cumulative_return_pct: cum_ret * 100.0,
        cagr_pct: cagr * 100.0,
        sharpe,
        sortino,
        max_drawdown_pct: max_dd * 100.0,
        calmar,
        win_rate_pct: win_rate,
        profit_factor,
        closed_trades: closed_pnls.len(),
        total_friction_pct_pts,
    }
}

fn simulate_causal_arm(
    dates: &[NaiveDate],
    start_idx: usize,
    bars_by_sym: &BTreeMap<String, Vec<Bar>>,
    closes_by_sym: &BTreeMap<String, Vec<f64>>,
    params: StrategyParams,
    cost_bps: f64,
) -> SimOutcome {
    let cost_frac = cost_bps / 10_000.0;
    let spy_closes = &closes_by_sym["SPY"];
    let trade_syms: Vec<String> = bars_by_sym
        .keys()
        .filter(|s| s.as_str() != "SPY")
        .cloned()
        .collect();

    let mut cash = 100_000.0_f64;
    let mut positions: BTreeMap<String, Position> = BTreeMap::new();
    let mut loss_streaks: BTreeMap<String, u32> = BTreeMap::new();
    let mut cooldown_until_idx: BTreeMap<String, usize> = BTreeMap::new();
    let mut closed_pnls: Vec<f64> = Vec::new();

    let n_eval = dates.len() - start_idx;
    let mut daily_gross = Vec::with_capacity(n_eval);
    let mut daily_friction = Vec::with_capacity(n_eval);
    let mut daily_net = Vec::with_capacity(n_eval);

    let mut prev_equity = cash;

    #[allow(clippy::needless_range_loop)]
    for t in start_idx..dates.len() {
        let sig_t = t - 1; // strictly causal: signal at close(t-1), execute at open(t)
        let mut day_friction_usd = 0.0_f64;

        // 1. Regime filter evaluated strictly on close(t-1)
        let spy_c = spy_closes[sig_t];
        let spy_sma20 = sma(spy_closes, sig_t, 20).unwrap_or(spy_c);
        let spy_sma50 = sma(spy_closes, sig_t, 50).unwrap_or(spy_c);
        let spy_vol20 = realized_vol_20(spy_closes, sig_t).unwrap_or(0.15);
        let bull_expansion = spy_c > spy_sma20 && spy_sma20 > spy_sma50 && spy_vol20 < 0.22;
        let risk_off = spy_c < spy_sma50;

        // 2. Exit SPY ballast defensively at open(t) if regime leaves BullExpansion
        if !bull_expansion {
            if let Some(pos) = positions.get("SPY").filter(|p| p.is_ballast).cloned() {
                let open_px = bars_by_sym["SPY"][t].open;
                let proceeds = pos.shares * open_px;
                let fee = proceeds * cost_frac;
                cash += proceeds - fee;
                day_friction_usd += fee;
                closed_pnls.push(proceeds - fee - pos.shares * pos.entry_price);
                positions.remove("SPY");
            }
        }

        // 3. Open new equity positions at open(t) from top momentum leaders on close(t-1)
        if !risk_off {
            let mut candidates: Vec<(String, f64)> = Vec::new();
            for sym in &trade_syms {
                if positions.contains_key(sym) {
                    continue;
                }
                if cooldown_until_idx.get(sym).is_some_and(|&until| t < until) {
                    continue;
                }
                let closes = &closes_by_sym[sym];
                let c = closes[sig_t];
                let Some(s20) = sma(closes, sig_t, 20) else {
                    continue;
                };
                let Some(s50) = sma(closes, sig_t, 50) else {
                    continue;
                };
                let r14 = rsi14(closes, sig_t).unwrap_or(50.0);
                if c > s20 && s20 > s50 && (45.0..=78.0).contains(&r14) {
                    let mom = c / closes[sig_t.saturating_sub(20)] - 1.0;
                    candidates.push((sym.clone(), mom));
                }
            }
            candidates.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

            let equity_open = cash
                + positions
                    .iter()
                    .map(|(s, p)| p.shares * bars_by_sym[s][t].open)
                    .sum::<f64>();

            for (sym, _) in candidates {
                let active_non_ballast = positions.values().filter(|p| !p.is_ballast).count();
                if active_non_ballast >= params.slots {
                    break;
                }
                let target_usd = (equity_open * params.weight_pct).min(cash * 0.98);
                if target_usd < 500.0 {
                    break;
                }
                let open_px = bars_by_sym[&sym][t].open;
                let shares = (target_usd / (open_px * (1.0 + cost_frac))).floor();
                if shares < 1.0 {
                    continue;
                }
                let notional = shares * open_px;
                let fee = notional * cost_frac;
                if notional + fee > cash {
                    continue;
                }
                cash -= notional + fee;
                day_friction_usd += fee;
                positions.insert(
                    sym,
                    Position {
                        shares,
                        entry_price: open_px,
                        stop_price: open_px * (1.0 - params.stop_loss_pct),
                        target_price: open_px * (1.0 + params.take_profit_pct),
                        is_ballast: false,
                    },
                );
            }
        }

        // 4. Deploy excess idle cash (> 15% reserve) into SPY ballast in confirmed BullExpansion
        if params.spy_ballast && bull_expansion && !positions.contains_key("SPY") {
            let equity_open = cash
                + positions
                    .iter()
                    .map(|(s, p)| p.shares * bars_by_sym[s][t].open)
                    .sum::<f64>();
            let reserve = equity_open * 0.15;
            let deploy = (cash - reserve).max(0.0);
            if deploy >= 1_000.0 {
                let open_px = bars_by_sym["SPY"][t].open;
                let shares = (deploy / (open_px * (1.0 + cost_frac))).floor();
                if shares >= 1.0 {
                    let notional = shares * open_px;
                    let fee = notional * cost_frac;
                    cash -= notional + fee;
                    day_friction_usd += fee;
                    positions.insert(
                        "SPY".to_owned(),
                        Position {
                            shares,
                            entry_price: open_px,
                            stop_price: open_px * 0.88,
                            target_price: open_px * 1.25,
                            is_ballast: true,
                        },
                    );
                }
            }
        }

        // 5. Intraday stop-loss / take-profit checks on bar(t) (adverse gap-through stop fill)
        let held_syms: Vec<String> = positions.keys().cloned().collect();
        for sym in held_syms {
            let bar = &bars_by_sym[&sym][t];
            let pos = positions[&sym].clone();
            let exit_px = if bar.open <= pos.stop_price {
                Some(bar.open) // adverse gap-through fill
            } else if bar.low <= pos.stop_price {
                Some(pos.stop_price)
            } else if bar.high >= pos.target_price {
                Some(pos.target_price)
            } else {
                None
            };
            if let Some(px) = exit_px {
                let proceeds = pos.shares * px;
                let fee = proceeds * cost_frac;
                cash += proceeds - fee;
                day_friction_usd += fee;
                let pnl = proceeds - fee - pos.shares * pos.entry_price;
                closed_pnls.push(pnl);
                positions.remove(&sym);
                if !pos.is_ballast {
                    if pnl < 0.0 {
                        let streak = loss_streaks.entry(sym.clone()).or_insert(0);
                        *streak += 1;
                        if params.loss_cooldown_losses > 0 && *streak >= params.loss_cooldown_losses
                        {
                            cooldown_until_idx.insert(sym, t + 2);
                            *streak = 0;
                        }
                    } else {
                        loss_streaks.insert(sym, 0);
                    }
                }
            }
        }

        // 6. Mark-to-market close(t)
        let close_equity = cash
            + positions
                .iter()
                .map(|(s, p)| p.shares * bars_by_sym[s][t].close)
                .sum::<f64>();
        let net_ret = close_equity / prev_equity - 1.0;
        let fric_ret = day_friction_usd / prev_equity;
        let gross_ret = net_ret + fric_ret;
        daily_gross.push(gross_ret);
        daily_friction.push(fric_ret);
        daily_net.push(net_ret);
        prev_equity = close_equity;
    }

    let metrics = compute_metrics(&daily_net, &daily_friction, &closed_pnls);
    SimOutcome {
        metrics,
        daily_gross,
        daily_friction,
        daily_net,
    }
}

fn block_bootstrap_diff(
    incumbent_net: &[f64],
    candidate_net: &[f64],
    reps: usize,
    block_len: usize,
) -> ([f64; 2], f64) {
    let n = incumbent_net.len().min(candidate_net.len());
    if n == 0 || reps == 0 {
        return ([0.0, 0.0], 0.5);
    }
    let blk = block_len.min(n).max(1);
    let max_start = n - blk + 1;
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut diffs = Vec::with_capacity(reps);
    let mut wins = 0usize;

    for _ in 0..reps {
        let mut inc_eq = 1.0_f64;
        let mut cand_eq = 1.0_f64;
        let mut filled = 0usize;
        while filled < n {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let start = ((seed >> 33) as usize) % max_start;
            let take = blk.min(n - filled);
            for k in 0..take {
                inc_eq *= 1.0 + incumbent_net[start + k];
                cand_eq *= 1.0 + candidate_net[start + k];
            }
            filled += take;
        }
        let years = n as f64 / 252.0;
        let inc_cagr = inc_eq.powf(1.0 / years) - 1.0;
        let cand_cagr = cand_eq.powf(1.0 / years) - 1.0;
        let diff_pct = (cand_cagr - inc_cagr) * 100.0;
        if diff_pct > 0.0 {
            wins += 1;
        }
        diffs.push(diff_pct);
    }
    diffs.sort_by(f64::total_cmp);
    let lo = diffs[(reps as f64 * 0.025) as usize];
    let hi = diffs[((reps as f64 * 0.975) as usize).min(reps - 1)];
    ([lo, hi], wins as f64 / reps as f64)
}

type AlignedSeries = (
    Vec<NaiveDate>,
    BTreeMap<String, Vec<Bar>>,
    BTreeMap<String, Vec<f64>>,
);

fn align_common_dates(raw: &BTreeMap<String, Vec<Bar>>) -> Result<AlignedSeries> {
    let mut common: Option<BTreeSet<NaiveDate>> = None;
    let mut maps: BTreeMap<String, BTreeMap<NaiveDate, Bar>> = BTreeMap::new();
    for (sym, bars) in raw {
        let mut m = BTreeMap::new();
        let mut ds = BTreeSet::new();
        for b in bars {
            ds.insert(b.date);
            m.insert(b.date, b.clone());
        }
        common = Some(match common {
            None => ds,
            Some(prev) => prev.intersection(&ds).copied().collect(),
        });
        maps.insert(sym.clone(), m);
    }
    let dates: Vec<NaiveDate> = common.unwrap_or_default().into_iter().collect();
    ensure!(
        dates.len() >= 55,
        "need at least 55 common XNYS sessions across all symbols (found {})",
        dates.len()
    );
    let mut aligned_bars = BTreeMap::new();
    let mut aligned_closes = BTreeMap::new();
    for (sym, m) in maps {
        let mut bs = Vec::with_capacity(dates.len());
        let mut cs = Vec::with_capacity(dates.len());
        for d in &dates {
            let b = m[d].clone();
            cs.push(b.close);
            bs.push(b);
        }
        aligned_bars.insert(sym.clone(), bs);
        aligned_closes.insert(sym, cs);
    }
    Ok((dates, aligned_bars, aligned_closes))
}

fn run_walk_forward(args: WalkForwardArgs) -> Result<()> {
    let raw = load_bars_dir(&args.bars_dir)?;
    let (dates, bars_by_sym, closes_by_sym) = align_common_dates(&raw)?;
    let start_idx = 50usize; // 50-bar warmup so SMA50 is strictly causal on first evaluated day
    let eval_dates = &dates[start_idx..];

    let incumbent_params = StrategyParams {
        slots: 6,
        weight_pct: 0.10,
        stop_loss_pct: 0.08,
        take_profit_pct: 0.18,
        spy_ballast: false,
        loss_cooldown_losses: 0,
    };
    let candidate_params = StrategyParams {
        slots: args.slots,
        weight_pct: args.weight_pct,
        stop_loss_pct: args.stop_loss_pct,
        take_profit_pct: args.take_profit_pct,
        spy_ballast: args.spy_ballast,
        loss_cooldown_losses: args.loss_cooldown_losses,
    };

    let spy_closes = &closes_by_sym["SPY"];
    let spy_rets: Vec<f64> = (start_idx..dates.len())
        .map(|i| spy_closes[i] / spy_closes[i - 1] - 1.0)
        .collect();
    let spy_metrics = compute_metrics(&spy_rets, &vec![0.0; spy_rets.len()], &[]);

    let inc_1x = simulate_causal_arm(
        &dates,
        start_idx,
        &bars_by_sym,
        &closes_by_sym,
        incumbent_params,
        args.cost_bps,
    );
    let inc_2x = simulate_causal_arm(
        &dates,
        start_idx,
        &bars_by_sym,
        &closes_by_sym,
        incumbent_params,
        args.cost_bps * 2.0,
    );
    let cand_1x = simulate_causal_arm(
        &dates,
        start_idx,
        &bars_by_sym,
        &closes_by_sym,
        candidate_params,
        args.cost_bps,
    );
    let cand_2x = simulate_causal_arm(
        &dates,
        start_idx,
        &bars_by_sym,
        &closes_by_sym,
        candidate_params,
        args.cost_bps * 2.0,
    );

    let (ci_1x, p_1x) =
        block_bootstrap_diff(&inc_1x.daily_net, &cand_1x.daily_net, args.bootstrap_reps, 21);
    let (ci_2x, p_2x) =
        block_bootstrap_diff(&inc_2x.daily_net, &cand_2x.daily_net, args.bootstrap_reps, 21);

    let summary = json!({
        "approval": "unproven",
        "eligible_for_promotion": false,
        "evaluation_mode": "retrospective",
        "sessions": eval_dates.len(),
        "first_session": eval_dates.first().unwrap().to_string(),
        "last_session": eval_dates.last().unwrap().to_string(),
        "universe_size": bars_by_sym.len(),
        "cost_bps_one_side": args.cost_bps,
        "spy": spy_metrics,
        "incumbent_1x": inc_1x.metrics,
        "incumbent_2x": inc_2x.metrics,
        "candidate_1x": cand_1x.metrics,
        "candidate_2x": cand_2x.metrics,
        "bootstrap": BootstrapSummary {
            reps: args.bootstrap_reps,
            block_sessions: 21,
            ann_return_diff_1x_ci95_pct: ci_1x,
            prob_candidate_beats_incumbent_1x: p_1x,
            ann_return_diff_2x_ci95_pct: ci_2x,
            prob_candidate_beats_incumbent_2x: p_2x,
        },
    });

    if let Some(ref out_dir) = args.out_dir {
        fs::create_dir_all(out_dir)?;
        fs::write(
            out_dir.join("summary.json"),
            serde_json::to_string_pretty(&summary)? + "\n",
        )?;

        let predeclared = dates[start_idx - 1].to_string();
        let spy_sessions: Vec<SpySession> = eval_dates
            .iter()
            .zip(spy_rets.iter())
            .map(|(d, &r)| SpySession {
                date: d.to_string(),
                total_return: r,
            })
            .collect();

        for (label, sim) in [("incumbent", &inc_1x), ("candidate", &cand_1x)] {
            let sessions: Vec<TraderSession> = eval_dates
                .iter()
                .enumerate()
                .map(|(i, d)| TraderSession {
                    date: d.to_string(),
                    gross_return: sim.daily_gross[i],
                    friction_cost: sim.daily_friction[i],
                    reported_net_return: Some(sim.daily_gross[i] - sim.daily_friction[i]),
                })
                .collect();
            let input = BenchmarkInput {
                benchmark_symbol: "SPY".to_owned(),
                benchmark_return_basis: BenchmarkReturnBasis::TotalReturn,
                evaluation_mode: EvaluationMode::Retrospective,
                predeclared_at: predeclared.clone(),
                source_id: format!("strategy-benchmark-{label}"),
                verification_ref: None,
                spy_sessions: spy_sessions.clone(),
                traders: vec![TraderSeriesInput {
                    trader_id: args.trader_id.clone(),
                    sessions,
                }],
            };
            fs::write(
                out_dir.join(format!("benchmark-input-{label}.json")),
                serde_json::to_string_pretty(&input)? + "\n",
            )?;
        }
    }

    if args.json {
        println!("{}", serde_json::to_string_pretty(&summary)?);
    } else {
        println!(
            "Causal Walk-Forward ({} sessions: {} -> {}, {} symbols, {:.1} bps/side):",
            eval_dates.len(),
            eval_dates.first().unwrap(),
            eval_dates.last().unwrap(),
            bars_by_sym.len(),
            args.cost_bps
        );
        println!(
            "  SPY Buy & Hold   : ret {:+6.2}% | CAGR {:+5.2}% | Sharpe {:5.3} | MaxDD {:5.2}%",
            spy_metrics.cumulative_return_pct,
            spy_metrics.cagr_pct,
            spy_metrics.sharpe,
            spy_metrics.max_drawdown_pct
        );
        println!(
            "  Incumbent (1x/2x): ret {:+6.2}% / {:+6.2}% | Sharpe {:5.3} / {:5.3} | MaxDD {:5.2}%",
            inc_1x.metrics.cumulative_return_pct,
            inc_2x.metrics.cumulative_return_pct,
            inc_1x.metrics.sharpe,
            inc_2x.metrics.sharpe,
            inc_1x.metrics.max_drawdown_pct
        );
        println!(
            "  Candidate (1x/2x): ret {:+6.2}% / {:+6.2}% | Sharpe {:5.3} / {:5.3} | MaxDD {:5.2}%",
            cand_1x.metrics.cumulative_return_pct,
            cand_2x.metrics.cumulative_return_pct,
            cand_1x.metrics.sharpe,
            cand_2x.metrics.sharpe,
            cand_1x.metrics.max_drawdown_pct
        );
        println!(
            "  Block Bootstrap  : 1x AnnDiff 95% CI [{:+.2}%, {:+.2}%] P(cand>inc)={:.1}% | 2x P={:.1}%",
            ci_1x[0],
            ci_1x[1],
            p_1x * 100.0,
            p_2x * 100.0
        );
    }
    Ok(())
}

fn session_close_utc(d: NaiveDate) -> Result<chrono::DateTime<Utc>> {
    let close_et = xnys_early_close_time_et(d)
        .unwrap_or_else(|| NaiveTime::from_hms_opt(16, 0, 0).expect("valid close time"));
    let local = New_York
        .from_local_datetime(&d.and_time(close_et))
        .earliest()
        .with_context(|| format!("resolving ET close for {d}"))?;
    Ok(local.with_timezone(&Utc))
}

fn run_build_dataset(args: BuildDatasetArgs) -> Result<()> {
    ensure!(
        !args.out_dir.exists(),
        "refusing to overwrite existing dataset directory: {}",
        args.out_dir.display()
    );
    let raw = load_bars_dir(&args.bars_dir)?;
    let (dates, bars_by_sym, closes_by_sym) = align_common_dates(&raw)?;

    let start_bound = match args.start_date {
        Some(ref s) => NaiveDate::parse_from_str(s, "%Y-%m-%d")?,
        None => dates[21.min(dates.len() - 1)],
    };
    let end_bound = match args.end_date {
        Some(ref s) => NaiveDate::parse_from_str(s, "%Y-%m-%d")?,
        None => *dates.last().unwrap(),
    };
    let mut eval_indices: Vec<usize> = dates
        .iter()
        .enumerate()
        .filter(|&(i, &d)| i >= 1 && d >= start_bound && d <= end_bound)
        .map(|(i, _)| i)
        .collect();
    if let Some(max_s) = args.max_sessions {
        if eval_indices.len() > max_s {
            let keep_from = eval_indices.len() - max_s;
            eval_indices = eval_indices[keep_from..].to_vec();
        }
    }
    ensure!(
        !eval_indices.is_empty(),
        "no evaluated sessions matched the requested date bounds"
    );
    let anchor_idx = eval_indices[0] - 1;
    let anchor_date = dates[anchor_idx];
    let eval_dates: Vec<NaiveDate> = eval_indices.iter().map(|&i| dates[i]).collect();

    fs::create_dir_all(args.out_dir.join("bars"))?;
    fs::create_dir_all(args.out_dir.join("snapshots"))?;

    let universe: Vec<String> = bars_by_sym.keys().cloned().collect();
    let half_spread = args.half_spread_bps / 10_000.0;
    let mut file_hashes: BTreeMap<String, String> = BTreeMap::new();

    let mut write_hashed = |rel: &str, bytes: &[u8]| -> Result<()> {
        let dest = args.out_dir.join(rel);
        fs::write(&dest, bytes)?;
        let digest = hex::encode(Sha256::digest(bytes));
        file_hashes.insert(rel.to_owned(), digest);
        Ok(())
    };

    // 1. manifest.json
    let manifest = json!({
        "schema_version": "controlled-mcp-dataset-v1",
        "dataset_id": args.dataset_id,
        "benchmark_symbol": "SPY",
        "benchmark_return_basis": "total_return",
        "evaluation_mode": "retrospective",
        "predeclared_at": anchor_date.to_string(),
        "registration_ref": "",
        "source_id": args.source_id,
        "verification_ref": Value::Null,
        "cost_model_ref": "explicit-bps-v1",
        "cost_schedule": {
            "commission_bps": args.commission_bps,
            "half_spread_bps": args.half_spread_bps,
            "slippage_bps": args.slippage_bps
        },
        "as_of_cutoff_et": "16:00:00",
        "universe": universe,
        "inverse_etfs": [],
        "anchor_session": anchor_date.to_string(),
        "sessions": eval_dates.iter().map(ToString::to_string).collect::<Vec<_>>()
    });
    write_hashed(
        "manifest.json",
        (serde_json::to_string_pretty(&manifest)? + "\n").as_bytes(),
    )?;

    // 2. spy.json
    let spy_bars = &bars_by_sym["SPY"];
    let spy_records: Vec<Value> = eval_indices
        .iter()
        .map(|&i| {
            let ret = spy_bars[i].close / spy_bars[i - 1].close - 1.0;
            json!({
                "date": spy_bars[i].date.to_string(),
                "open": spy_bars[i].open,
                "close": spy_bars[i].close,
                "total_return": ret
            })
        })
        .collect();
    write_hashed(
        "spy.json",
        (serde_json::to_string_pretty(&spy_records)? + "\n").as_bytes(),
    )?;

    // 3. bars/<SYM>.json (strictly truncated at last evaluated session)
    let last_eval_idx = *eval_indices.last().unwrap();
    for (sym, bars) in &bars_by_sym {
        let out_bars: Vec<Value> = bars[..=last_eval_idx]
            .iter()
            .map(|b| {
                json!({
                    "date": b.date.to_string(),
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "volume": b.volume,
                    "bid": b.close * (1.0 - half_spread),
                    "ask": b.close * (1.0 + half_spread)
                })
            })
            .collect();
        write_hashed(
            &format!("bars/{sym}.json"),
            (serde_json::to_string_pretty(&out_bars)? + "\n").as_bytes(),
        )?;
    }

    // 4. snapshots/<DATE>.json for anchor_session and every decision session
    let mut decision_indices = vec![anchor_idx];
    for &i in &eval_indices[..eval_indices.len().saturating_sub(1)] {
        decision_indices.push(i);
    }
    for idx in decision_indices {
        let d = dates[idx];
        let close_dt = session_close_utc(d)?;
        let as_of_utc = close_dt.to_rfc3339();
        let expires_at_utc = (close_dt + Duration::hours(24)).to_rfc3339();
        let mut quotes = BTreeMap::new();
        let mut ground_truth = BTreeMap::new();
        let mut tactical_cards = BTreeMap::new();
        let mut desk_cards = BTreeMap::new();

        for (sym, bars) in &bars_by_sym {
            let b = &bars[idx];
            let closes = &closes_by_sym[sym];
            let s20 = sma(closes, idx, 20).unwrap_or(b.close);
            let s50 = sma(closes, idx, 50).unwrap_or(b.close);
            let r14 = rsi14(closes, idx).unwrap_or(50.0);
            quotes.insert(
                sym.clone(),
                json!({
                    "symbol": sym,
                    "last_price": b.close,
                    "bid": b.close * (1.0 - half_spread),
                    "ask": b.close * (1.0 + half_spread),
                    "volume": b.volume,
                    "as_of_utc": as_of_utc
                }),
            );
            let mut numeric = BTreeMap::new();
            numeric.insert("price".to_owned(), b.close);
            numeric.insert("sma20".to_owned(), s20);
            numeric.insert("sma50".to_owned(), s50);
            numeric.insert("rsi14".to_owned(), r14);
            let card = json!({
                "symbol": sym,
                "price": b.close,
                "sma20": s20,
                "sma50": s50,
                "rsi14": r14,
                "is_inverse_etf": false,
                "is_leveraged_etf": false
            });
            let card_json = serde_json::to_string(&card)?;
            let snap_sha = hex::encode(Sha256::digest(card_json.as_bytes()));
            let pack = GroundTruthPackProto {
                symbol: sym.clone(),
                snapshot_id: format!("gt-{sym}-{d}"),
                snapshot_sha256: snap_sha,
                as_of_utc: as_of_utc.clone(),
                expires_at_utc: expires_at_utc.clone(),
                spot_price: FixedDecimal::from_str_exact(&format!("{:.4}", b.close))
                    .ok()
                    .and_then(|d| DecimalValue::from_fixed(d).ok()),
                numeric_ground_truth: numeric,
                decision_card_json: card_json,
                ..Default::default()
            };
            ground_truth.insert(sym.clone(), pack);
            tactical_cards.insert(sym.clone(), card.clone());
            desk_cards.insert(sym.clone(), card);
        }

        let snap = json!({
            "as_of_session": d.to_string(),
            "as_of_utc": as_of_utc,
            "quotes": quotes,
            "ground_truth": ground_truth,
            "desk_cards": desk_cards,
            "tactical_cards": tactical_cards,
            "opportunities": [],
            "options_chains": {},
            "watchlist": universe,
            "focus_categories": [],
            "news": []
        });
        write_hashed(
            &format!("snapshots/{d}.json"),
            (serde_json::to_string_pretty(&snap)? + "\n").as_bytes(),
        )?;
    }

    // 5. Sorted LF-terminated inputs.sha256
    let mut manifest_lines = String::new();
    for (rel, digest) in &file_hashes {
        manifest_lines.push_str(&format!("{digest}  {rel}\n"));
    }
    fs::write(args.out_dir.join("inputs.sha256"), manifest_lines)?;

    let out = json!({
        "dataset_id": args.dataset_id,
        "out_dir": args.out_dir.display().to_string(),
        "anchor_session": anchor_date.to_string(),
        "first_session": eval_dates.first().unwrap().to_string(),
        "last_session": eval_dates.last().unwrap().to_string(),
        "session_count": eval_dates.len(),
        "universe": universe,
        "file_count": file_hashes.len()
    });
    if args.json {
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        println!(
            "Built controlled-mcp-dataset-v1 pack `{}` at {} ({} sessions: {} -> {}, {} files).",
            args.dataset_id,
            args.out_dir.display(),
            eval_dates.len(),
            eval_dates.first().unwrap(),
            eval_dates.last().unwrap(),
            file_hashes.len()
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::WalkForward(args) => run_walk_forward(args),
        Command::BuildDataset(args) => run_build_dataset(args),
    }
}
