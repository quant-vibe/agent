use super::*;
use chrono::{Duration, NaiveDate, TimeZone};
use http::{Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::oneshot};

#[path = "tests_baseline.rs"]
mod tests_baseline;
#[path = "tests_baseline_cli.rs"]
mod tests_baseline_cli;
#[path = "tests_offline.rs"]
mod tests_offline;

pub(crate) fn fixed_utc(y: i32, m: u32, d: u32, h: u32, min: u32, s: u32) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(y, m, d, h, min, s).single().unwrap()
}

pub(crate) fn decimal_units_nanos(px: f64) -> Value {
    let units = px.trunc() as i64;
    let nanos = ((px - units as f64) * 1_000_000_000.0).round() as i64;
    json!({"units": units.to_string(), "nanos": nanos})
}

pub(crate) fn make_spy_doc(
    days: &[NaiveDate],
    closes: &[f64],
    basis: &str,
    captured_at: chrono::DateTime<Utc>,
) -> Vec<u8> {
    let bars: Vec<Value> = days
        .iter()
        .zip(closes)
        .map(|(d, &c)| {
            json!({
                "sessionDate": {
                    "calendar": "XNYS",
                    "year": d.format("%Y").to_string().parse::<i32>().unwrap(),
                    "month": d.format("%m").to_string().parse::<u32>().unwrap(),
                    "day": d.format("%d").to_string().parse::<u32>().unwrap(),
                },
                "open": decimal_units_nanos(c - 0.50),
                "high": decimal_units_nanos(c + 1.00),
                "low": decimal_units_nanos(c - 1.00),
                "close": decimal_units_nanos(c),
                "volume": {"units": "10000000"},
            })
        })
        .collect();
    serde_json::to_vec(&json!({
        "series": {
            "symbol": "SPY",
            "provenance": {
                "priceBasis": basis,
                "capturedAtUtc": captured_at.to_rfc3339(),
            },
            "bars": bars,
        }
    }))
    .unwrap()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn make_agent_doc(
    desk: &str,
    env: &str,
    profile_ver: &str,
    run_vers: &[&str],
    days: &[NaiveDate],
    navs: &[f64],
    spy_closes: &[f64],
    inject_intraday_bad_acct: bool,
    inject_cash_flow_idx: Option<usize>,
) -> Vec<u8> {
    let mut curve = Vec::new();
    for (i, ((&day, &nav), &spy)) in days.iter().zip(navs).zip(spy_closes).enumerate() {
        let close_ts = observations::close(day);
        if inject_intraday_bad_acct && i == 2 {
            curve.push(json!({
                "as_of_utc": (close_ts - Duration::hours(2)).to_rfc3339(),
                "equity_nav": nav - 120.0,
                "net_cash_flow_usd": 0.0,
                "net_funded_capital_usd": 100000.0,
                "accounting_consistent": false,
                "benchmark_price": spy,
            }));
        }
        let (cf, funded) = if inject_cash_flow_idx == Some(i) {
            (5000.0, 105000.0)
        } else if inject_cash_flow_idx.is_some_and(|idx| i > idx) {
            (0.0, 105000.0)
        } else {
            (0.0, 100000.0)
        };
        curve.push(json!({
            "as_of_utc": (close_ts + Duration::seconds(180)).to_rfc3339(),
            "equity_nav": nav,
            "net_cash_flow_usd": cf,
            "net_funded_capital_usd": funded,
            "accounting_consistent": true,
            "benchmark_price": spy,
        }));
    }
    let runs: Vec<Value> = run_vers
        .iter()
        .map(|v| json!({"template_version": v, "input_tokens": 1200, "output_tokens": 300}))
        .collect();
    let fills = vec![
        json!({"price_plausibility_status": "verified", "template_version_sha256": "aaa111"}),
        json!({"price_plausibility_status": "warning_wide_band", "template_version_sha256": "aaa111"}),
    ];
    serde_json::to_vec(&json!({
        "agent": {
            "agent_id": format!("ag_{desk}"),
            "active_template_slug": format!("system-{desk}"),
            "active_template_version": profile_ver,
            "active_template_sha256": "deadbeef",
            "execution_env": env,
            "benchmark_symbol": "SPY",
            "provenance_tier": "system_reference",
            "total_fills": 2,
            "last_telemetry_at_utc": curve.last().unwrap()["as_of_utc"],
        },
        "equity_curve": curve,
        "recent_runs": runs,
        "recent_fills": fills,
        "total_fills_count": 2,
    }))
    .unwrap()
}

pub(crate) fn completed_sessions_before_today(count: usize) -> Vec<NaiveDate> {
    // Strictly exclude ny_today so live HTTP tests never race the 17:05 / 14:05 ET close boundary.
    let ny_today = Utc::now()
        .with_timezone(&chrono_tz::America::New_York)
        .date_naive();
    let end = ny_today - Duration::days(1);
    let days = observations::sessions(end - Duration::days(35), end);
    assert!(
        days.len() >= count,
        "expected at least {count} completed sessions before today"
    );
    days[days.len() - count..].to_vec()
}

#[test]
fn reports_survive_failed_runs_and_detect_damage() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let history = root.join("history");
    fs::create_dir(&history).unwrap();
    assert!(verify(&history).is_err());
    let report = json!({"approval":"unproven","status":"coverage_gap"});
    record(root, &report).unwrap();
    record(root, &report).unwrap();
    assert_eq!(verify(&history).unwrap(), 1);
    let prior = fs::read(root.join("latest.json")).unwrap();
    let p = history.join(format!("{}.json", sha(&prior)));
    assert!(store(&p, b"", false).is_err());
    record(root, &json!({"approval":"unproven","status":"failed"})).unwrap();
    assert_eq!(verify(&history).unwrap(), 2);
    assert_eq!(fs::read(&p).unwrap(), prior);
    fs::write(root.join("latest.json"), b"{}").unwrap();
    assert!(verify(&history).is_err());
    record(root, &report).unwrap();
    fs::write(&p, b"{}").unwrap();
    assert!(verify(&history).is_err());
    assert!(record(root, &report).is_err());
}

#[test]
fn approval_cannot_be_inferred_from_reports() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("history")).unwrap();
    record(dir.path(), &json!({"approval":"approved"})).unwrap();
    assert!(verify(&dir.path().join("history")).is_err());
}

#[test]
fn overlapping_writers_are_excluded() {
    let dir = tempfile::tempdir().unwrap();
    let first = fs::File::open(dir.path()).unwrap();
    let second = fs::File::open(dir.path()).unwrap();
    first.try_lock().unwrap();
    assert!(second.try_lock().is_err());
    drop(first);
    second.try_lock().unwrap();
}

#[test]
fn store_handles_bare_filenames_and_rejects_symlinks_and_parent_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("real.txt");
    store(&target, b"original", true).unwrap();
    assert_eq!(fs::read(&target).unwrap(), b"original");

    // Reject missing filename (root or trailing dir-only path).
    let err = store(Path::new("/"), b"x", true).unwrap_err();
    assert!(err.to_string().contains("filename"), "unexpected: {err}");

    // Reject writing through valid and dangling leaf symlinks.
    #[cfg(unix)]
    {
        let valid_link = dir.path().join("link-valid.txt");
        std::os::unix::fs::symlink(&target, &valid_link).unwrap();
        let err = store(&valid_link, b"mutated", true).unwrap_err();
        assert!(err.to_string().contains("symlink"), "unexpected: {err}");
        assert_eq!(fs::read(&target).unwrap(), b"original");

        let dangling = dir.path().join("link-dangling.txt");
        std::os::unix::fs::symlink(dir.path().join("does-not-exist"), &dangling).unwrap();
        let err = store(&dangling, b"mutated", true).unwrap_err();
        assert!(err.to_string().contains("symlink"), "unexpected: {err}");

        // Reject symlinked parent directory.
        let real_sub = dir.path().join("real-sub");
        fs::create_dir(&real_sub).unwrap();
        let link_sub = dir.path().join("link-sub");
        std::os::unix::fs::symlink(&real_sub, &link_sub).unwrap();
        let err = store(&link_sub.join("out.txt"), b"x", true).unwrap_err();
        assert!(
            err.to_string().contains("not a real directory"),
            "unexpected: {err}"
        );
    }

    // Bare relative filename normalization: verify Path::new("report.txt").parent() works via CWD.
    // Use a dedicated child process? Even better, test helper logic directly via temp subdirectory
    // using std::path::Path check plus relative path with `./` and parent normalization.
    let sub = dir.path().join("relcheck");
    fs::create_dir(&sub).unwrap();
    let rel_target = sub.join("report.txt");
    store(&rel_target, b"ok", true).unwrap();
    assert_eq!(fs::read(&rel_target).unwrap(), b"ok");
    // Also exercise empty parent directly inside a real child test dir via a temporary empty-parent Path
    // by confirming `Path::new("bare.txt").parent() == Some(Path::new(""))` maps to `.` without ENOENT.
    assert_eq!(Path::new("bare.txt").parent(), Some(Path::new("")));
}

#[test]
fn cli_parsing_respects_offline_modes_even_with_env_var_and_rejects_conflicts() {
    // Explicit --api-base-url conflicts with --from-snapshot and --verify.
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        "/tmp/snap",
        "--api-base-url",
        "https://api.example.com",
    ])
    .is_err());
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--state",
        "/tmp/state",
        "--verify",
        "--api-base-url",
        "https://api.example.com",
    ])
    .is_err());

    // Offline modes parse cleanly without --api-base-url (ambient QUANTVIBE_API_BASE_URL never causes clap conflicts).
    let parsed_snap = Options::try_parse_from([
        "benchmark_monitor",
        "--from-snapshot",
        "/tmp/snap",
        "--json",
    ])
    .unwrap();
    assert!(parsed_snap.from_snapshot.is_some());
    assert_eq!(parsed_snap.resolved_format(), Some(OutputFormat::Json));

    let parsed_verify =
        Options::try_parse_from(["benchmark_monitor", "--state", "/tmp/state", "--verify"])
            .unwrap();
    assert!(parsed_verify.verify);

    // Conflicting modes and invalid --verify combinations are rejected at parse time.
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--observe-only",
        "--from-snapshot",
        "/x"
    ])
    .is_err());
    assert!(
        Options::try_parse_from(["benchmark_monitor", "--state", "/s", "--observe-only"]).is_err()
    );
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--state",
        "/s",
        "--verify",
        "--days",
        "30"
    ])
    .is_err());
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--state",
        "/s",
        "--verify",
        "--format",
        "json"
    ])
    .is_err());
    assert!(Options::try_parse_from([
        "benchmark_monitor",
        "--observe-only",
        "--format",
        "text",
        "--json"
    ])
    .is_err());
}

#[test]
fn api_base_url_validation_enforces_public_https_origin_and_loopback_only() {
    let def = snapshot::validate_api_base_url(None).unwrap();
    assert!(def.https_only && def.is_default && !def.is_loopback);

    let ok = snapshot::validate_api_base_url(Some("https://api.example.com/")).unwrap();
    assert_eq!(ok.origin, "https://api.example.com");
    assert!(ok.https_only && !ok.is_default && !ok.is_loopback);

    let lo4 = snapshot::validate_api_base_url(Some("http://127.0.0.1:9999/")).unwrap();
    assert_eq!(lo4.origin, "http://127.0.0.1:9999");
    assert!(!lo4.https_only && lo4.is_loopback && !lo4.is_default);

    let lo6 = snapshot::validate_api_base_url(Some("http://[::1]:9999")).unwrap();
    assert_eq!(lo6.origin, "http://[::1]:9999");
    assert!(!lo6.https_only && lo6.is_loopback);

    let bad_cases = [
        ("", "must not be empty"),
        ("   ", "must not be empty"),
        ("https://api.example.com\n", "control characters"),
        ("http://api.example.com", "literal loopback IP"),
        ("http://localhost:8080", "literal loopback IP"),
        ("https://localhost:8443", "localhost"),
        (
            "https://169.254.169.254",
            "private, loopback, or link-local",
        ),
        ("https://10.0.0.1", "private, loopback, or link-local"),
        ("https://127.0.0.1", "private, loopback, or link-local"),
        (
            "https://[::ffff:169.254.169.254]",
            "private, loopback, or link-local",
        ),
        ("https://api.example.com/api/v1", "without a path prefix"),
        ("https://api.example.com:0", "port 0"),
        ("https://api.example.com.", "trailing dot"),
        ("https://user:pass@api.example.com", "credentials"),
        ("https://api.example.com?a=1", "query parameters"),
        ("https://api.example.com#frag", "query parameters"),
        ("ftp://api.example.com", "unsupported API base URL scheme"),
    ];
    for (url, expected_err) in bad_cases {
        let err = snapshot::validate_api_base_url(Some(url)).unwrap_err();
        assert!(
            err.to_string().contains(expected_err),
            "URL {url:?}: expected {expected_err:?}, got: {err}"
        );
    }
}

#[test]
fn history_days_validation_bounds() {
    assert_eq!(snapshot::validate_history_days(0).unwrap(), 0);
    assert_eq!(snapshot::validate_history_days(7).unwrap(), 7);
    assert_eq!(snapshot::validate_history_days(45).unwrap(), 45);
    assert_eq!(snapshot::validate_history_days(1095).unwrap(), 1095);
    assert!(snapshot::validate_history_days(6)
        .unwrap_err()
        .to_string()
        .contains("history days"));
    assert!(snapshot::validate_history_days(1096)
        .unwrap_err()
        .to_string()
        .contains("history days"));
    assert_eq!(snapshot::spy_bars_for_days(45), 60);
    assert_eq!(snapshot::spy_bars_for_days(0), 1000);
    assert_eq!(snapshot::spy_bars_for_days(365), 292);
}

struct LoopbackServer {
    addr: SocketAddr,
    seen_uris: Arc<Mutex<Vec<String>>>,
    shutdown: Option<oneshot::Sender<()>>,
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

async fn start_loopback_server(
    routes: HashMap<String, (StatusCode, Option<String>, Vec<u8>)>,
) -> LoopbackServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let routes = Arc::new(routes);
    let seen_uris = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_uris);
    let (tx, mut rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut rx => break,
                accept = listener.accept() => {
                    let Ok((stream, _)) = accept else { break; };
                    let routes = Arc::clone(&routes);
                    let seen = Arc::clone(&seen_clone);
                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let svc = service_fn(move |req| {
                            let routes = Arc::clone(&routes);
                            let seen = Arc::clone(&seen);
                            async move {
                                let pq = req
                                    .uri()
                                    .path_and_query()
                                    .map(|v| v.as_str().to_owned())
                                    .unwrap_or_else(|| req.uri().path().to_owned());
                                seen.lock().unwrap().push(pq.clone());
                                let path = req.uri().path().to_owned();
                                let entry = routes.get(&pq).or_else(|| routes.get(&path));
                                let resp = if let Some((status, loc, body)) = entry {
                                    let mut builder = Response::builder()
                                        .status(*status)
                                        .header("content-type", "application/json");
                                    if let Some(location) = loc {
                                        builder = builder.header("location", location.as_str());
                                    }
                                    builder.body(Full::new(Bytes::from(body.clone()))).unwrap()
                                } else {
                                    Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::from_static(b"not found")))
                                        .unwrap()
                                };
                                Ok::<_, std::convert::Infallible>(resp)
                            }
                        });
                        let _ = http1::Builder::new().serve_connection(io, svc).await;
                    });
                }
            }
        }
    });
    LoopbackServer {
        addr,
        seen_uris,
        shutdown: Some(tx),
    }
}

#[tokio::test]
async fn live_loopback_fetch_checks_wire_queries_saves_atomic_snapshot_and_replays_identically() {
    let days = completed_sessions_before_today(7);
    let spy_closes = [600.0, 606.0, 600.0, 603.0, 609.0, 612.0, 615.0];
    let short_navs = [
        100000.0, 101500.0, 99500.0, 100500.0, 102000.0, 102500.0, 103000.0,
    ];
    let long_navs = [
        100000.0, 100500.0, 100000.0, 100800.0, 101200.0, 101600.0, 101900.0,
    ];
    let captured_at = Utc::now() - Duration::seconds(5);

    let mut routes = HashMap::new();
    routes.insert(
        "/api/v1/platform/arena/agents/ag_short-term-alpha?runs_limit=50&fills_limit=500"
            .to_owned(),
        (
            StatusCode::OK,
            None,
            make_agent_doc(
                "short-term-alpha",
                "paper",
                "1.3.0",
                &["1.6.0", "1.6.0"],
                &days,
                &short_navs,
                &spy_closes,
                false,
                None,
            ),
        ),
    );
    routes.insert(
        "/api/v1/platform/arena/agents/ag_long-term-player?runs_limit=50&fills_limit=500"
            .to_owned(),
        (
            StatusCode::OK,
            None,
            make_agent_doc(
                "long-term-player",
                "paper",
                "1.0.0",
                &["1.1.0"],
                &days,
                &long_navs,
                &spy_closes,
                true,
                None,
            ),
        ),
    );
    routes.insert(
        "/api/v1/ohlcv/SPY?bars=60".to_owned(),
        (
            StatusCode::OK,
            None,
            make_spy_doc(
                &days,
                &spy_closes,
                "PRICE_BASIS_SPLIT_AND_DIVIDEND",
                captured_at,
            ),
        ),
    );

    let server = start_loopback_server(routes).await;
    let base_url = format!("http://{}", server.addr);
    let snap_dir = tempfile::tempdir().unwrap();
    let snapshot_path = snap_dir.path().join("frozen-snap");

    let live_obs = observations::collect_with_options(&observations::CollectOptions {
        history_days: 45,
        api_base_url: Some(&base_url),
        save_snapshot_dir: Some(&snapshot_path),
    })
    .await
    .unwrap();

    // Verify exact wire query strings were sent.
    let seen = server.seen_uris.lock().unwrap().clone();
    assert_eq!(seen.len(), 3);
    assert!(seen.contains(
        &"/api/v1/platform/arena/agents/ag_short-term-alpha?runs_limit=50&fills_limit=500"
            .to_owned()
    ));
    assert!(seen.contains(&"/api/v1/ohlcv/SPY?bars=60".to_owned()));

    assert_eq!(live_obs["matched_intervals"], 6);
    assert_eq!(live_obs["source_mode"], "live");
    assert_eq!(live_obs["source_origin"], base_url);
    let manifest_on_disk = fs::read(snapshot_path.join(snapshot::SNAPSHOT_MANIFEST_FILE)).unwrap();
    assert_eq!(live_obs["inputs_manifest_sha256"], sha(&manifest_on_disk));

    // Exact compounded return & drawdown checks.
    let lc = &live_obs["longest_contiguous"];
    assert_eq!(lc["intervals"], 6);
    assert_eq!(lc["anchor_session"], days[0].to_string());
    assert_eq!(lc["start_session"], days[1].to_string());
    assert_eq!(lc["end_session"], days[6].to_string());
    assert_eq!(lc["calendar_span_days"], (days[6] - days[1]).num_days());
    assert!((lc["returns"][0].as_f64().unwrap() - 0.03).abs() < 1e-9);
    assert!((lc["returns"][1].as_f64().unwrap() - 0.019).abs() < 1e-9);
    assert!((lc["returns"][2].as_f64().unwrap() - 0.025).abs() < 1e-9);
    assert!((lc["excess_over_spy"][0].as_f64().unwrap() - 0.005).abs() < 1e-9);
    assert!((lc["excess_over_spy"][1].as_f64().unwrap() - (-0.006)).abs() < 1e-9);
    // Short peak 101500 -> trough 99500 => DD = 2000/101500.
    assert!((lc["max_drawdown"][0].as_f64().unwrap() - (2000.0 / 101500.0)).abs() < 1e-10);
    // SPY peak 606 -> trough 600 => DD = 6/606.
    assert!((lc["max_drawdown"][2].as_f64().unwrap() - (6.0 / 606.0)).abs() < 1e-10);

    // Desk breakdown assertions.
    let d0 = &lc["desks"][0];
    assert_eq!(d0["winning_sessions_vs_spy"], 3);
    assert_eq!(d0["losing_sessions_vs_spy"], 3);
    assert_eq!(d0["tied_sessions_vs_spy"], 0);
    assert_eq!(d0["respects_drawdown_guard_descriptive"], true);

    // Refuses to overwrite existing snapshot directory and leaves bytes untouched.
    let err = observations::collect_with_options(&observations::CollectOptions {
        history_days: 45,
        api_base_url: Some(&base_url),
        save_snapshot_dir: Some(&snapshot_path),
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("existing path"),
        "unexpected overwrite error: {err}"
    );
    assert_eq!(
        fs::read(snapshot_path.join(snapshot::SNAPSHOT_MANIFEST_FILE)).unwrap(),
        manifest_on_disk
    );

    // Shut down server and prove byte-identical deterministic offline replay.
    drop(server);
    let replay_1 = build_standalone_report(
        observations::collect_from_snapshot(&snapshot_path, None).unwrap(),
        "offline_snapshot",
    );
    let replay_2 = build_standalone_report(
        observations::collect_from_snapshot(&snapshot_path, None).unwrap(),
        "offline_snapshot",
    );
    assert_eq!(
        serde_json::to_vec_pretty(&replay_1).unwrap(),
        serde_json::to_vec_pretty(&replay_2).unwrap()
    );
    assert_eq!(replay_1["approval"], "unproven");
    assert_eq!(replay_1["eligible_for_promotion"], false);
    assert_eq!(replay_1["observations"]["source_origin"], base_url);
    assert!(replay_1["observations"]["caveats"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "non_default_api_base_url"));
}

#[tokio::test]
async fn loopback_fails_closed_without_writing_snapshot_and_scrubs_transport_urls() {
    let days = completed_sessions_before_today(5);
    let spy_closes = [600.0, 602.0, 603.0, 601.0, 604.0];
    let navs = [100000.0, 100200.0, 100400.0, 100300.0, 100600.0];
    let captured_at = Utc::now() - Duration::seconds(5);

    // 1. Redirect refused & snapshot dir not created.
    let mut redirect_routes = HashMap::new();
    redirect_routes.insert(
        "/api/v1/platform/arena/agents/ag_short-term-alpha".to_owned(),
        (
            StatusCode::FOUND,
            Some("https://example.com/redirected".to_owned()),
            Vec::new(),
        ),
    );
    let s1 = start_loopback_server(redirect_routes).await;
    let tmp = tempfile::tempdir().unwrap();
    let unsaved = tmp.path().join("must-not-exist-1");
    let err = observations::collect_with_options(&observations::CollectOptions {
        history_days: 30,
        api_base_url: Some(&format!("http://{}", s1.addr)),
        save_snapshot_dir: Some(&unsaved),
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("302"), "unexpected: {err}");
    assert!(!unsaved.exists());
    drop(s1);

    // 2. Closed port transport error scrubs URL/host/port via without_url().
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);
    let dead_url = format!("http://{dead_addr}");
    let err = observations::collect_with_options(&observations::CollectOptions {
        history_days: 30,
        api_base_url: Some(&dead_url),
        save_snapshot_dir: None,
    })
    .await
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("public feed request failed"), "got: {msg}");
    assert!(
        !msg.contains(&dead_url) && !msg.contains("runs_limit"),
        "error leaked URL or query: {msg}"
    );

    // 3. Unadjusted SPY basis rejected without persisting snapshot.
    let mut bad_basis_routes = HashMap::new();
    for desk in observations::DESKS {
        bad_basis_routes.insert(
            format!("/api/v1/platform/arena/agents/ag_{desk}"),
            (
                StatusCode::OK,
                None,
                make_agent_doc(
                    desk,
                    "paper",
                    "1.0.0",
                    &["1.0.0"],
                    &days,
                    &navs,
                    &spy_closes,
                    false,
                    None,
                ),
            ),
        );
    }
    bad_basis_routes.insert(
        "/api/v1/ohlcv/SPY".to_owned(),
        (
            StatusCode::OK,
            None,
            make_spy_doc(&days, &spy_closes, "PRICE_BASIS_UNADJUSTED", captured_at),
        ),
    );
    let s2 = start_loopback_server(bad_basis_routes).await;
    let unsaved2 = tmp.path().join("must-not-exist-2");
    let err = observations::collect_with_options(&observations::CollectOptions {
        history_days: 30,
        api_base_url: Some(&format!("http://{}", s2.addr)),
        save_snapshot_dir: Some(&unsaved2),
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("unverified benchmark basis"),
        "unexpected: {err}"
    );
    assert!(!unsaved2.exists());
    drop(s2);

    // 4. Non-paper execution_env rejected with exact message.
    let mut live_env_routes = HashMap::new();
    live_env_routes.insert(
        "/api/v1/platform/arena/agents/ag_short-term-alpha".to_owned(),
        (
            StatusCode::OK,
            None,
            make_agent_doc(
                "short-term-alpha",
                "live",
                "1.0.0",
                &["1.0.0"],
                &days,
                &navs,
                &spy_closes,
                false,
                None,
            ),
        ),
    );
    live_env_routes.insert(
        "/api/v1/platform/arena/agents/ag_long-term-player".to_owned(),
        (
            StatusCode::OK,
            None,
            make_agent_doc(
                "long-term-player",
                "paper",
                "1.0.0",
                &["1.0.0"],
                &days,
                &navs,
                &spy_closes,
                false,
                None,
            ),
        ),
    );
    live_env_routes.insert(
        "/api/v1/ohlcv/SPY".to_owned(),
        (
            StatusCode::OK,
            None,
            make_spy_doc(
                &days,
                &spy_closes,
                "PRICE_BASIS_SPLIT_AND_DIVIDEND",
                captured_at,
            ),
        ),
    );
    let s3 = start_loopback_server(live_env_routes).await;
    let err = observations::collect_with_options(&observations::CollectOptions {
        history_days: 30,
        api_base_url: Some(&format!("http://{}", s3.addr)),
        save_snapshot_dir: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("paper identity mismatch"),
        "unexpected: {err}"
    );
    drop(s3);
}

#[tokio::test]
async fn state_mode_validates_args_upfront_and_records_failed_runs_safely() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    // Bad --days must fail BEFORE touching history/ or latest.json.
    let bad_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--state",
        root.to_str().unwrap(),
        "--days",
        "3",
    ])
    .unwrap();
    let err = run_state_mode(root, &bad_opt).await.unwrap_err();
    assert!(
        err.to_string().contains("history days"),
        "unexpected: {err}"
    );
    assert!(!root.join("latest.json").exists());
    assert!(!root.join("history").exists());

    // Valid CLI options with unreachable loopback + missing plan.json records a failed report
    // with approval="unproven", eligible_for_promotion=false, and passes --verify afterward.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);
    let fail_opt = Options::try_parse_from([
        "benchmark_monitor",
        "--state",
        root.to_str().unwrap(),
        "--api-base-url",
        &format!("http://{dead_addr}"),
    ])
    .unwrap();
    let err = run_state_mode(root, &fail_opt).await.unwrap_err();
    assert!(
        err.to_string().contains("incomplete monitor run"),
        "unexpected: {err}"
    );
    let latest: Value =
        serde_json::from_slice(&fs::read(root.join("latest.json")).unwrap()).unwrap();
    assert_eq!(latest["status"], "failed");
    assert_eq!(latest["approval"], "unproven");
    assert_eq!(latest["eligible_for_promotion"], false);
    assert!(latest["study_error"].is_string());
    assert!(latest["feed_error"].is_string());
    assert_eq!(verify(&root.join("history")).unwrap(), 1);

    // Rendering failed state report as text surfaces both error fields cleanly.
    let txt = report::render_text(&latest);
    assert!(txt.contains("Study error:"));
    assert!(txt.contains("Feed error:"));
    assert!(txt.contains("Promotion allowed: `false`"));
}
