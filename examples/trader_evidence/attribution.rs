//! Review evidence for catalysts and forgone trades, never an additive performance adjustment.
use anyhow::{ensure, Result};
use chrono::{DateTime, NaiveDate, Utc};
use quant_agent::benchmark::SpySession;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct News {
    pub source_ref: String,
    pub available_at: DateTime<Utc>,
    pub decided_at: DateTime<Utc>,
    pub rule: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Veto {
    pub observation_id: String,
    pub decision_session: NaiveDate,
    pub exit_session: NaiveDate,
    // Incumbent outcome after costs, relative to initial portfolio NAV, not trade notional.
    pub incumbent_net_bp: f64,
}

#[derive(Debug, Default, Serialize)]
pub struct Attribution {
    pub news_observations: usize,
    pub veto_count: usize,
    pub avoided_losses_bp: f64,
    pub missed_gains_bp: f64,
}

pub fn audit(news: &[News], vetoes: &[Veto], sessions: &[SpySession]) -> Result<Attribution> {
    let mut result = Attribution {
        news_observations: news.len(),
        veto_count: vetoes.len(),
        ..Default::default()
    };
    let dates: BTreeSet<_> = sessions.iter().map(|s| s.date.trim()).collect();
    for item in news {
        let decision_day = item
            .decided_at
            .with_timezone(&chrono_tz::America::New_York)
            .date_naive();
        ensure!(
            dates.contains(decision_day.to_string().as_str()),
            "news decision outside study calendar"
        );
        ensure!(
            item.available_at < item.decided_at,
            "news not yet available at decision time"
        );
        ensure!(
            !item.source_ref.trim().is_empty() && !item.rule.trim().is_empty(),
            "news needs source and rule"
        );
    }
    let mut ids = BTreeSet::new();
    for v in vetoes {
        ensure!(
            !v.observation_id.trim().is_empty() && ids.insert(v.observation_id.trim()),
            "invalid or repeated veto"
        );
        ensure!(
            v.decision_session < v.exit_session
                && dates.contains(v.decision_session.to_string().as_str())
                && dates.contains(v.exit_session.to_string().as_str()),
            "unresolved or misaligned veto"
        );
        ensure!(v.incumbent_net_bp.is_finite(), "non-finite contribution");
        result.avoided_losses_bp += (-v.incumbent_net_bp).max(0.0);
        result.missed_gains_bp += v.incumbent_net_bp.max(0.0);
    }
    ensure!(
        result.avoided_losses_bp.is_finite() && result.missed_gains_bp.is_finite(),
        "attribution overflow"
    );
    Ok(result)
}
