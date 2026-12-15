//! Zero-mock regression tests for session-aware cycle backoff across
//! `ScheduleMode::Hours23_5`, `ScheduleMode::Ats24_5`, and `ScheduleMode::Legacy16h`.

use chrono::{DateTime, TimeZone, Utc};
use quant_agent::config::{
    AgentConfig, DEFAULT_CLOSED_INTERVAL_SECONDS, DEFAULT_WEEKEND_INTERVAL_SECONDS,
};
use quant_agent::cycle_guards::{
    compute_session_aware_sleep_duration, compute_session_aware_sleep_duration_at,
    next_session_open_utc,
};
use quant_agent::permission::ScheduleMode;
use std::collections::BTreeMap;
use std::time::Duration;

#[test]
fn session_aware_backoff_respects_overnight_modes_and_wake_clamps() {
    let default_cfg = AgentConfig::default();
    assert_eq!(
        default_cfg.closed_interval_seconds,
        DEFAULT_CLOSED_INTERVAL_SECONDS
    );
    assert_eq!(
        default_cfg.weekend_interval_seconds,
        DEFAULT_WEEKEND_INTERVAL_SECONDS
    );

    let txt = r#"
        agent_id: "backoff-agent"
        template_slug: "system-long-term-player"
        adapter: "deterministic"
        interval_seconds: 900
        closed_interval_seconds: 1800
        weekend_interval_seconds: 3600
        min_discretionary_close_rr: 0.75
    "#;
    let mut parsed = AgentConfig::parse_txtpb(txt).unwrap();
    parsed.validate().unwrap();
    assert_eq!(parsed.closed_interval_seconds, 1800);
    assert_eq!(parsed.weekend_interval_seconds, 3600);
    assert_eq!(parsed.risk_overrides.min_discretionary_close_rr, Some(0.75));

    let mut env = BTreeMap::new();
    env.insert("QUANTVIBE_CLOSED_INTERVAL_SECONDS".into(), "2400".into());
    env.insert("QUANTVIBE_WEEKEND_INTERVAL_SECONDS".into(), "5400".into());
    parsed.apply_env_map(&env).unwrap();
    assert_eq!(parsed.closed_interval_seconds, 2400);
    assert_eq!(parsed.weekend_interval_seconds, 5400);

    // Mon 10:00 EST (RTH) -> interval_seconds (900s)
    let rth_ts = Utc.with_ymd_and_hms(2026, 12, 14, 15, 0, 0).unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration(&parsed, rth_ts),
        Duration::from_secs(900)
    );

    // Mon 07:00 EST (PreMarket 04:00-09:30 ET) -> interval_seconds (900s)
    let pre_ts = Utc.with_ymd_and_hms(2026, 12, 14, 12, 0, 0).unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration(&parsed, pre_ts),
        Duration::from_secs(900)
    );

    // Mon 21:00 EST (2026-12-15T02:00:00Z): Overnight is tradeable under default Hours23_5 & Ats24_5!
    let overnight_ts = Utc.with_ymd_and_hms(2026, 12, 15, 2, 0, 0).unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration(&parsed, overnight_ts),
        Duration::from_secs(900)
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            2400,
            5400,
            ScheduleMode::Ats24_5,
            true,
            overnight_ts,
        ),
        Duration::from_secs(900)
    );
    // Legacy16h treats 21:00 EST as Closed -> closed_interval_seconds (2400s)
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            2400,
            5400,
            ScheduleMode::Legacy16h,
            true,
            overnight_ts,
        ),
        Duration::from_secs(2400)
    );

    // Mon 20:30 EST (2026-12-15T01:30:00Z): Hours23_5 MaintenanceBreak clamps to 21:00 EST (1800s)
    let maint_ts = Utc.with_ymd_and_hms(2026, 12, 15, 1, 30, 0).unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            2400,
            5400,
            ScheduleMode::Hours23_5,
            true,
            maint_ts,
        ),
        Duration::from_secs(1800)
    );

    // Sat 12:00 EST (Weekend Closed) -> weekend_interval_seconds (5400s)
    let sat_ts = Utc.with_ymd_and_hms(2026, 12, 12, 17, 0, 0).unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration(&parsed, sat_ts),
        Duration::from_secs(5400)
    );

    // Sun 20:30 EST (2026-12-14T01:30:00Z): Hours23_5 clamps weekend sleep to wake at 21:00 EST (1800s)
    let sun_2030_et = Utc.with_ymd_and_hms(2026, 12, 14, 1, 30, 0).unwrap();
    let sun_open_235 = next_session_open_utc(sun_2030_et, ScheduleMode::Hours23_5, true).unwrap();
    assert_eq!(
        sun_open_235,
        Utc.with_ymd_and_hms(2026, 12, 14, 2, 0, 0).unwrap()
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            1800,
            3600,
            ScheduleMode::Hours23_5,
            true,
            sun_2030_et,
        ),
        Duration::from_secs(1800)
    );
    // At Sun 21:00 EST in Hours23_5, Overnight is active -> interval_seconds (900s)
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            1800,
            3600,
            ScheduleMode::Hours23_5,
            true,
            sun_open_235,
        ),
        Duration::from_secs(900)
    );

    // Sun 19:45 EST (2026-12-14T00:45:00Z): Ats24_5 clamps weekend sleep to wake at 20:00 EST (900s)
    let sun_1945_et = Utc.with_ymd_and_hms(2026, 12, 14, 0, 45, 0).unwrap();
    let sun_open_245 = next_session_open_utc(sun_1945_et, ScheduleMode::Ats24_5, true).unwrap();
    assert_eq!(
        sun_open_245,
        Utc.with_ymd_and_hms(2026, 12, 14, 1, 0, 0).unwrap()
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            600,
            1800,
            3600,
            ScheduleMode::Ats24_5,
            true,
            sun_1945_et,
        ),
        Duration::from_secs(900)
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            600,
            1800,
            3600,
            ScheduleMode::Ats24_5,
            true,
            sun_open_245,
        ),
        Duration::from_secs(600)
    );

    // Legacy16h wake-at-open clamp: 10 minutes before Mon 04:00 EST (09:00 UTC) -> clamped to 600s
    let pre_open_minus_10m = Utc.with_ymd_and_hms(2026, 12, 14, 8, 50, 0).unwrap();
    let expected_open =
        next_session_open_utc(pre_open_minus_10m, ScheduleMode::Legacy16h, true).unwrap();
    assert_eq!(
        expected_open,
        DateTime::parse_from_rfc3339("2026-12-14T09:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            1800,
            3600,
            ScheduleMode::Legacy16h,
            true,
            pre_open_minus_10m,
        ),
        Duration::from_secs(600)
    );

    // Sub-second before open never spins at 0s (always >= 1s)
    let sub_sec_before_open = Utc
        .with_ymd_and_hms(2026, 12, 14, 1, 59, 59)
        .unwrap()
        .checked_add_signed(chrono::Duration::milliseconds(400))
        .unwrap();
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            900,
            1800,
            3600,
            ScheduleMode::Hours23_5,
            true,
            sub_sec_before_open,
        ),
        Duration::from_secs(1)
    );

    // Non-extended-hours mode treats PreMarket as inactive and wakes at 09:30 EST (14:30 UTC)
    let pre_0920_et = Utc.with_ymd_and_hms(2026, 12, 14, 14, 20, 0).unwrap();
    assert_eq!(
        next_session_open_utc(pre_0920_et, ScheduleMode::Hours23_5, false).unwrap(),
        Utc.with_ymd_and_hms(2026, 12, 14, 14, 30, 0).unwrap()
    );
    assert_eq!(
        compute_session_aware_sleep_duration_at(
            300,
            1800,
            3600,
            ScheduleMode::Hours23_5,
            false,
            pre_0920_et,
        ),
        Duration::from_secs(600)
    );

    // 0 disables closed/weekend backoff (falls back to interval_seconds)
    assert_eq!(
        compute_session_aware_sleep_duration_at(900, 0, 0, ScheduleMode::Hours23_5, true, sat_ts),
        Duration::from_secs(900)
    );
}
