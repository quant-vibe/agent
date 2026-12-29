//! Run the real model adapter against a loopback proxy with no healthy servers.
//! No broker, credentials, model calls or external connections are needed.
use anyhow::{ensure, Context, Result};
use quant_agent::{
    adapters::{
        agent_swarm::{AgentSwarmAdapter, SwarmAdapterMode, SwarmHarness},
        AdapterError,
    },
    cycle_retry::ProviderRetry,
};
use std::{
    net::{Ipv4Addr, TcpListener},
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Proxy(Child);

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let address = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()?;
    let routes = dir.path().join("routes.yml");
    std::fs::write(
        &routes,
        r#"http:
  routers:
    inference:
      rule: PathPrefix(`/`)
      service: pool
  services:
    pool:
      loadBalancer:
        servers: []
"#,
    )?;
    let mut proxy = Proxy(
        Command::new("traefik")
            .env_clear()
            .env("PATH", std::env::var_os("PATH").context("missing PATH")?)
            .current_dir(dir.path())
            .arg(format!("--entrypoints.model.address={address}"))
            .arg(format!("--providers.file.filename={}", routes.display()))
            .spawn()
            .context("Traefik must be installed on PATH")?,
    );
    let endpoint = format!("http://{address}");
    let client = reqwest::Client::builder().no_proxy().build()?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            ensure!(proxy.0.try_wait()?.is_none(), "proxy exited early");
            if client
                .get(&endpoint)
                .send()
                .await
                .is_ok_and(|r| r.status() == 503)
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;

    let mut retry = ProviderRetry::default();
    let usual = Duration::from_secs(3600);
    for (attempt, range) in [(1, 270..=330), (2, 540..=660)] {
        let adapter = AgentSwarmAdapter::new(
            SwarmAdapterMode::Codex,
            &endpoint,
            SwarmHarness::Codex,
            None,
            None,
        )?;
        let failure = adapter
            .get_pool_status()
            .await
            .expect_err("empty pool must fail");
        ensure!(
            matches!(failure, AdapterError::HttpStatus { status: 503, .. }),
            "unexpected adapter failure: {failure}"
        );
        retry.record(Some(&failure.into()));
        let wait = retry.delay(usual).context("503 did not arm a retry")?;
        ensure!(range.contains(&wait.as_secs()));
        println!(
            "Attempt {attempt} returned HTTP 503. Next delay {} seconds.",
            wait.as_secs()
        );
        if attempt == 1 {
            let start = Instant::now();
            tokio::time::sleep(wait).await;
            ensure!(start.elapsed() >= wait);
        }
    }
    Ok(())
}
