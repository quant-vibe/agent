use crate::broker::{
    AssetSpec, Broker, BrokerError, BrokerFill, DailyOrderStats, LiveQuote, MarketClock, OpenOrder,
    OrderStatusSnapshot, OrderSubmission, ReplaceOrderRequest,
};
use crate::config::ExecutionEnv;
use crate::decimal::FixedDecimal;
use crate::permission::{
    infer_us_market_session_with_mode, resolve_effective_schedule_mode, MarketSession, ScheduleMode,
};
use crate::risk::{
    AccountSnapshot, AssetType, OrderIntent, OrderSide, OrderType, PositionSnapshot,
};
use crate::symbols::{canonicalize_symbol, to_alpaca_symbol};
use alpaca_markets::{
    is_real_alpaca_host, validate_key_prefix, validate_trading_url_parsed, Account, AlpacaClient,
    AlpacaClientConfig, AlpacaCredentials, AlpacaEnvironment, AlpacaError, Asset, AssetClass,
    CreateOrderRequest, ListFillActivitiesParams, ListOrdersParams, Order,
    OrderClass as WireOrderClass, OrderSide as WireOrderSide, OrderType as WireOrderType,
    PositionIntent as WirePositionIntent, QueryOrderStatus,
    ReplaceOrderRequest as WireReplaceOrderRequest, StopLossSpec, TakeProfitSpec, TimeInForce,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::time::Duration;
use tokio::sync::Mutex;
use url::{Host, Url};

pub use alpaca_markets::{ALPACA_DATA_BASE_URL, ALPACA_LIVE_BASE_URL, ALPACA_PAPER_BASE_URL};

/// Canonical Alpaca Trading API v2 order payload re-exported from `alpaca-markets`.
pub type AlpacaOrderResponse = Order;

const MAX_SYNCED_FILL_CACHE: usize = 2000;
const MAX_ORDER_PAGES: usize = 5;
const ORDER_PAGE_LIMIT: u16 = 500;
const DEFAULT_MAX_RETRIES: usize = 3;
const DEFAULT_INITIAL_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 5_000;

/// Enforces the 4-lock Live Trading Safety Gate:
/// - Paper mode requires `(ExecutionEnv::Paper, alpaca_paper == true)`.
/// - Live mode requires ALL FOUR simultaneously:
///   1. `execution_env == ExecutionEnv::Live`
///   2. `alpaca_paper == false`
///   3. `allow_live_flag == true` (`--allow-live`)
///   4. `confirm_live_trading == true` (`QUANTVIBE_CONFIRM_LIVE_TRADING=true` or `confirm_live_trading: true`)
///
/// All inconsistent or unlocked combinations fail closed.
pub fn resolve_alpaca_endpoint(
    execution_env: ExecutionEnv,
    alpaca_paper: bool,
    allow_live_flag: bool,
    confirm_live_trading: bool,
) -> Result<(&'static str, bool), BrokerError> {
    match (
        execution_env,
        alpaca_paper,
        allow_live_flag,
        confirm_live_trading,
    ) {
        (ExecutionEnv::Paper, true, _, _) => Ok((ALPACA_PAPER_BASE_URL, false)),
        (ExecutionEnv::Live, false, true, true) => Ok((ALPACA_LIVE_BASE_URL, true)),
        (ExecutionEnv::Live, false, false, _) => Err(BrokerError::LiveSafetyGateBlocked(
            "live execution requires explicit `--allow-live` CLI flag (lock 3 of 4 missing)".into(),
        )),
        (ExecutionEnv::Live, false, true, false) => Err(BrokerError::LiveSafetyGateBlocked(
            "live real-money execution requires explicit confirmation `QUANTVIBE_CONFIRM_LIVE_TRADING=true` or `confirm_live_trading: true` (lock 4 of 4 missing)".into(),
        )),
        (ExecutionEnv::Live, true, _, _) => Err(BrokerError::LiveSafetyGateBlocked(
            "execution_env=live conflicts with alpaca_paper=true (lock 2 of 4 mismatch)".into(),
        )),
        (ExecutionEnv::Paper, false, _, _) => Err(BrokerError::LiveSafetyGateBlocked(
            "alpaca_paper=false conflicts with execution_env=paper (lock 1 of 4 mismatch)".into(),
        )),
    }
}

fn alpaca_env(is_live: bool) -> AlpacaEnvironment {
    if is_live {
        AlpacaEnvironment::Live
    } else {
        AlpacaEnvironment::Paper
    }
}

fn is_strict_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Strictly validates Alpaca API key prefix (`PK*` paper vs `AK*` live).
pub fn validate_alpaca_key_prefix(api_key: &str, is_live: bool) -> Result<(), BrokerError> {
    validate_key_prefix(api_key, alpaca_env(is_live))
        .map_err(|e| BrokerError::MissingCredentials(e.to_string()))
}

/// Resolves and strictly validates the Alpaca API endpoint using `alpaca-markets`:
/// rejects userinfo (`@`), trailing dots, query/fragment/custom paths, non-443 HTTPS ports,
/// and arbitrary hosts; allows ONLY `https://api.alpaca.markets` in live and ONLY
/// `https://paper-api.alpaca.markets` or strict loopback `http://` in paper.
pub fn resolve_alpaca_endpoint_with_base_override(
    execution_env: ExecutionEnv,
    alpaca_paper: bool,
    allow_live_flag: bool,
    confirm_live_trading: bool,
    base_url_override: Option<&str>,
) -> Result<(String, bool), BrokerError> {
    let (default_endpoint, is_live) = resolve_alpaca_endpoint(
        execution_env,
        alpaca_paper,
        allow_live_flag,
        confirm_live_trading,
    )?;
    let Some(raw) = base_url_override.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok((default_endpoint.to_string(), is_live));
    };

    let clean = raw.trim_end_matches('/');
    let parsed = validate_trading_url_parsed(clean, alpaca_env(is_live), !is_live)
        .map_err(|e| BrokerError::LiveSafetyGateBlocked(e.to_string()))?;

    let path = parsed.path().trim_end_matches('/');
    if !path.is_empty() {
        return Err(BrokerError::LiveSafetyGateBlocked(format!(
            "ALPACA_BASE_URL must not contain a custom path prefix (`{path}`)"
        )));
    }
    if parsed.scheme().eq_ignore_ascii_case("https") {
        let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
        return Ok((format!("https://{host}"), is_live));
    }
    Ok((clean.to_string(), false))
}

fn parse_http_status_from_msg(msg: &str) -> Option<u16> {
    let rest = msg.trim_start().strip_prefix("HTTP ")?;
    let digits = rest.split_whitespace().next()?;
    digits.parse::<u16>().ok()
}

fn map_alpaca_error(err: AlpacaError) -> BrokerError {
    match err {
        AlpacaError::LiveExecutionLocked(m) | AlpacaError::InvalidEndpoint(m) => {
            BrokerError::LiveSafetyGateBlocked(m)
        }
        AlpacaError::Auth(m) => {
            if let Some(status) = parse_http_status_from_msg(&m) {
                BrokerError::HttpStatus { status, body: m }
            } else {
                BrokerError::MissingCredentials(m)
            }
        }
        AlpacaError::NotFound(m) => BrokerError::HttpStatus {
            status: 404,
            body: m,
        },
        AlpacaError::RateLimited { message, .. } => BrokerError::HttpStatus {
            status: 429,
            body: message,
        },
        AlpacaError::OrderRejected { status, message } => BrokerError::HttpStatus {
            status,
            body: message,
        },
        AlpacaError::Validation(m) | AlpacaError::Parse(m) => BrokerError::OrderRejected(m),
        AlpacaError::Http(m) => {
            if let Some(status) = parse_http_status_from_msg(&m) {
                BrokerError::HttpStatus { status, body: m }
            } else {
                BrokerError::Io(std::io::Error::other(m))
            }
        }
    }
}

fn is_retryable_alpaca_error(err: &AlpacaError) -> (bool, Option<u64>) {
    match err {
        AlpacaError::RateLimited {
            retry_after_secs, ..
        } => (true, *retry_after_secs),
        AlpacaError::Http(msg) => match parse_http_status_from_msg(msg) {
            Some(status) => (status >= 500 || status == 429, None),
            // Transport / connection error without HTTP status
            None => (true, None),
        },
        _ => (false, None),
    }
}

#[derive(Default)]
struct SyncedFillCache {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl SyncedFillCache {
    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }

    fn insert(&mut self, id: String) {
        if self.set.contains(&id) {
            return;
        }
        if self.order.len() >= MAX_SYNCED_FILL_CACHE {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        self.set.insert(id.clone());
        self.order.push_back(id);
    }
}

/// Strictly local Alpaca execution broker backed by `alpaca-markets::AlpacaClient`.
/// Credentials are kept inside `AlpacaClient` and never exposed to adapters or `QuantVibeClient`.
pub struct AlpacaBroker {
    client: AlpacaClient,
    base_url: String,
    is_live: bool,
    has_data_endpoint: bool,
    synced_fill_ids: Mutex<SyncedFillCache>,
    max_retries: usize,
    initial_backoff_ms: u64,
    schedule_mode: ScheduleMode,
}

impl fmt::Debug for AlpacaBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlpacaBroker")
            .field("base_url", &self.base_url)
            .field("is_live", &self.is_live)
            .field("api_key", &"[REDACTED]")
            .field("secret_key", &"[REDACTED]")
            .finish()
    }
}

impl AlpacaBroker {
    pub fn new(
        api_key: String,
        secret_key: String,
        execution_env: ExecutionEnv,
        alpaca_paper: bool,
        allow_live_flag: bool,
        confirm_live_trading: bool,
    ) -> Result<Self, BrokerError> {
        Self::new_with_base_override(
            api_key,
            secret_key,
            execution_env,
            alpaca_paper,
            allow_live_flag,
            confirm_live_trading,
            None,
        )
    }

    pub fn new_with_base_override(
        api_key: String,
        secret_key: String,
        execution_env: ExecutionEnv,
        alpaca_paper: bool,
        allow_live_flag: bool,
        confirm_live_trading: bool,
        base_url_override: Option<&str>,
    ) -> Result<Self, BrokerError> {
        let (endpoint, is_live) = resolve_alpaca_endpoint_with_base_override(
            execution_env,
            alpaca_paper,
            allow_live_flag,
            confirm_live_trading,
            base_url_override,
        )?;
        Self::new_with_base_url(api_key, secret_key, endpoint, is_live)
    }

    pub fn new_with_base_url(
        api_key: String,
        secret_key: String,
        base_url: String,
        is_live: bool,
    ) -> Result<Self, BrokerError> {
        if api_key.trim().is_empty() || secret_key.trim().is_empty() {
            return Err(BrokerError::MissingCredentials(
                "ALPACA_API_KEY and ALPACA_SECRET_KEY must both be set".into(),
            ));
        }
        validate_alpaca_key_prefix(&api_key, is_live)?;
        let env = alpaca_env(is_live);
        let creds = AlpacaCredentials::new(env, api_key, secret_key)
            .map_err(|e| BrokerError::MissingCredentials(e.to_string()))?;

        let clean_base = base_url.trim().trim_end_matches('/').to_string();
        let is_loopback = Url::parse(&clean_base)
            .ok()
            .is_some_and(|u| u.scheme().eq_ignore_ascii_case("http") && is_strict_loopback(&u));
        let real_host = is_real_alpaca_host(&clean_base);

        let mut cfg = AlpacaClientConfig::for_environment(env, creds, is_live);
        cfg.connect_timeout = Duration::from_secs(10);
        cfg.request_timeout = Duration::from_secs(30);
        if is_loopback {
            cfg = cfg.with_loopback_urls(clean_base.clone(), clean_base.clone());
        } else {
            cfg.trading_base_url = clean_base.clone();
            cfg.data_base_url = ALPACA_DATA_BASE_URL.to_string();
        }
        let client = AlpacaClient::new(cfg).map_err(map_alpaca_error)?;

        Ok(Self {
            client,
            base_url: clean_base,
            is_live,
            has_data_endpoint: real_host || is_loopback,
            synced_fill_ids: Mutex::new(SyncedFillCache::default()),
            max_retries: DEFAULT_MAX_RETRIES,
            initial_backoff_ms: DEFAULT_INITIAL_BACKOFF_MS,
            schedule_mode: ScheduleMode::Hours23_5,
        })
    }

    pub fn with_schedule_mode(mut self, mode: ScheduleMode) -> Self {
        self.schedule_mode = mode;
        self
    }

    pub fn with_retry_config(mut self, max_retries: usize, initial_backoff_ms: u64) -> Self {
        self.max_retries = max_retries;
        self.initial_backoff_ms = initial_backoff_ms;
        self
    }

    pub fn is_live(&self) -> bool {
        self.is_live
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn retry_backoff(&self, attempt: usize, retry_after_secs: Option<u64>) -> Duration {
        if let Some(secs) = retry_after_secs {
            return Duration::from_millis(secs.saturating_mul(1000).min(MAX_BACKOFF_MS));
        }
        let ms = self
            .initial_backoff_ms
            .saturating_mul(1u64 << attempt.min(6))
            .min(MAX_BACKOFF_MS);
        Duration::from_millis(ms)
    }

    /// Idempotent retry wrapper for GET calls on HTTP 429/5xx and transient transport errors.
    async fn retry_get<T, F, Fut>(&self, mut op: F) -> Result<T, BrokerError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, AlpacaError>>,
    {
        let attempts = self.max_retries + 1;
        for attempt in 0..attempts {
            match op().await {
                Ok(val) => return Ok(val),
                Err(err) => {
                    let (retryable, retry_after) = is_retryable_alpaca_error(&err);
                    if attempt + 1 < attempts && retryable {
                        tokio::time::sleep(self.retry_backoff(attempt, retry_after)).await;
                        continue;
                    }
                    return Err(map_alpaca_error(err));
                }
            }
        }
        unreachable!("retry loop always returns")
    }

    pub async fn get_order(&self, order_id: &str) -> Result<AlpacaOrderResponse, BrokerError> {
        self.retry_get(|| self.client.get_order(order_id)).await
    }

    pub async fn get_order_by_client_order_id(
        &self,
        client_order_id: &str,
    ) -> Result<AlpacaOrderResponse, BrokerError> {
        self.retry_get(|| self.client.get_order_by_client_id(client_order_id))
            .await
    }

    fn verify_account_health(&self, acct: &Account) -> Result<(), BrokerError> {
        acct.verify_health(alpaca_env(self.is_live), &self.base_url)
            .map_err(|e| BrokerError::AccountUnhealthy(e.to_string()))?;
        if acct.transfers_blocked {
            return Err(BrokerError::AccountUnhealthy(
                "Alpaca account blocked/suspended (transfers_blocked=true)".into(),
            ));
        }
        let acct_num = acct.account_number.trim();
        if !self.is_live && is_real_alpaca_host(&self.base_url) && acct_num.is_empty() {
            return Err(BrokerError::AccountUnhealthy(
                "paper Alpaca /v2/account response missing `PA*` account_number".into(),
            ));
        }
        Ok(())
    }

    async fn fetch_paginated_orders(
        &self,
        status: QueryOrderStatus,
        after: Option<&str>,
    ) -> Result<Vec<Order>, BrokerError> {
        self.fetch_paginated_orders_with_nested(status, after, false)
            .await
    }

    async fn fetch_paginated_orders_with_nested(
        &self,
        status: QueryOrderStatus,
        after: Option<&str>,
        nested: bool,
    ) -> Result<Vec<Order>, BrokerError> {
        let after_dt: Option<DateTime<Utc>> = match after.map(str::trim).filter(|s| !s.is_empty()) {
            None => None,
            Some(s) => Some(
                DateTime::parse_from_rfc3339(s)
                    .map_err(|e| {
                        BrokerError::OrderRejected(format!(
                            "invalid RFC 3339 `after` timestamp `{s}`: {e}"
                        ))
                    })?
                    .with_timezone(&Utc),
            ),
        };

        let mut all = Vec::new();
        let mut seen_ids: HashSet<String> = HashSet::new();
        let mut until: Option<DateTime<Utc>> = None;

        for _page in 0..MAX_ORDER_PAGES {
            let params = ListOrdersParams {
                status,
                limit: ORDER_PAGE_LIMIT,
                after: after_dt,
                until,
                direction: Some("desc".to_string()),
                nested,
                symbols: Vec::new(),
            };
            let batch = self.retry_get(|| self.client.list_orders(&params)).await?;
            let batch_len = batch.len();
            let mut last_ts: Option<DateTime<Utc>> = None;
            let mut new_in_page = 0usize;

            for o in batch {
                if let Some(t) = o.created_at.or(o.submitted_at) {
                    last_ts = Some(t);
                }
                if seen_ids.insert(o.id.clone()) {
                    all.push(o);
                    new_in_page += 1;
                }
            }
            if batch_len < usize::from(ORDER_PAGE_LIMIT) || new_in_page == 0 {
                break;
            }
            let Some(next_until) = last_ts else {
                break;
            };
            if until == Some(next_until) {
                break;
            }
            until = Some(next_until);
        }
        Ok(all)
    }

    async fn fetch_fill_activities_fallback(
        &self,
        known_order_ids: &HashSet<String>,
        synced_guard: &SyncedFillCache,
    ) -> Result<Vec<BrokerFill>, BrokerError> {
        let mut out = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_activity_ids: HashSet<String> = HashSet::new();
        const MAX_ACTIVITY_PAGES: usize = 3;
        const ACTIVITY_PAGE_SIZE: u16 = 100;

        for _ in 0..MAX_ACTIVITY_PAGES {
            let params = ListFillActivitiesParams {
                direction: Some("desc".to_string()),
                page_size: Some(ACTIVITY_PAGE_SIZE),
                page_token: page_token.clone(),
                after: None,
                until: None,
            };
            let batch = match self
                .retry_get(|| self.client.list_fill_activities(&params))
                .await
            {
                Ok(b) => b,
                Err(_) => break,
            };
            let batch_len = batch.len();
            let mut last_id: Option<String> = None;
            let mut new_in_page = 0usize;

            for act in batch {
                let act_id = act.id.trim().to_string();
                if act_id.is_empty() || !seen_activity_ids.insert(act_id.clone()) {
                    continue;
                }
                last_id = Some(act_id.clone());
                new_in_page += 1;

                let ord_id = act.order_id.trim();
                if !ord_id.is_empty() && known_order_ids.contains(ord_id) {
                    continue;
                }
                // Always key FILL activity records by unique activity ID (`alpaca-act-{act_id}`)
                // so multiple partial fills sharing the same `order_id` never collide or drop.
                let client_fill_id = format!("alpaca-act-{act_id}");
                if synced_guard.contains(&client_fill_id) {
                    continue;
                }
                let symbol = canonicalize_symbol(&act.symbol);
                if symbol.is_empty() {
                    continue;
                }
                let Some(side) = parse_alpaca_side(&act.side) else {
                    continue;
                };
                let Ok(quantity) = parse_alpaca_decimal("activity.qty", &act.qty) else {
                    continue;
                };
                let Ok(fill_price) = parse_alpaca_decimal("activity.price", &act.price) else {
                    continue;
                };
                if !quantity.is_positive() || !fill_price.is_positive() {
                    continue;
                }
                let asset_type = if parse_occ_option_symbol_full(&symbol).is_some() {
                    AssetType::Option
                } else {
                    AssetType::Equity
                };
                let Ok(notional) = quantity
                    .checked_mul(fill_price)
                    .and_then(|v| v.checked_mul(asset_type.contract_multiplier()))
                else {
                    continue;
                };
                let (option_type, strike, expiration) =
                    resolve_option_metadata(&symbol, asset_type);
                let executed_at_utc = if act.transaction_time.trim().is_empty() {
                    Utc::now().to_rfc3339()
                } else {
                    act.transaction_time.trim().to_string()
                };
                out.push(BrokerFill {
                    client_fill_id,
                    broker_order_ref: if ord_id.is_empty() {
                        act_id
                    } else {
                        ord_id.to_string()
                    },
                    symbol: symbol.clone(),
                    asset_type,
                    side,
                    order_type: OrderType::Limit,
                    quantity,
                    fill_price,
                    notional,
                    fee: FixedDecimal::ZERO,
                    realized_pnl: FixedDecimal::ZERO,
                    option_type,
                    strike,
                    expiration,
                    executed_at_utc,
                    rationale: format!(
                        "Synced Alpaca FILL activity: {} {} @ {}",
                        side.as_wire_str(),
                        symbol,
                        fill_price
                    ),
                });
            }
            if batch_len < usize::from(ACTIVITY_PAGE_SIZE) || new_in_page == 0 {
                break;
            }
            if page_token == last_id {
                break;
            }
            page_token = last_id;
        }
        Ok(out)
    }
}

/// Checks whether a broker order's `client_order_id` belongs to this `quant-agent` instance:
/// - Always matches the current deterministic agent-scoped prefix `qv-{sha256(agent_id)[..8]}-*`.
/// - Also matches legacy `quant-agent` v0 auto-generated prefixes (`ord-<uuid>`,
///   `det-<ticker>-<8hex>`, `quantvibe-*`) so fills placed before the prefix upgrade still sync.
/// - Strictly rejects foreign/manual user orders (`manual-*`, arbitrary strings, empty IDs)
///   and other agents' `qv-<different8hex>-*` prefixes.
pub fn is_agent_owned_client_order_id(client_order_id: &str, agent_prefix: &str) -> bool {
    let cid = client_order_id.trim();
    if cid.is_empty() {
        return false;
    }
    if cid.starts_with(agent_prefix) {
        return true;
    }
    if cid.starts_with("exit_") && !crate::exit_manager::is_gateway_owned_exit_cid(cid) {
        return true;
    }
    if let Some(after_qv) = cid.strip_prefix("qv-") {
        if after_qv.len() >= 9
            && after_qv.as_bytes()[8] == b'-'
            && after_qv[..8].bytes().all(|b| b.is_ascii_hexdigit())
        {
            return false;
        }
    }
    if let Some(rest) = cid.strip_prefix("ord-") {
        if uuid::Uuid::parse_str(rest).is_ok() {
            return true;
        }
    }
    if let Some(rest) = cid.strip_prefix("det-") {
        if let Some((sym_part, hex_part)) = rest.rsplit_once('-') {
            if !sym_part.is_empty()
                && hex_part.len() == 8
                && hex_part.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return true;
            }
        }
    }
    cid.starts_with("quantvibe-")
}

/// Sorts fills chronologically (oldest first) and computes exact fixed-point `realized_pnl`
/// for closing fills (selling long or covering short, including 100x option multipliers)
/// whenever the broker omitted `realized_pnl` (`0`).
pub fn compute_chronological_realized_pnl(fills: &mut [BrokerFill]) {
    fills.sort_by(|a, b| {
        a.executed_at_utc
            .cmp(&b.executed_at_utc)
            .then_with(|| a.client_fill_id.cmp(&b.client_fill_id))
    });

    let mut positions: BTreeMap<String, (FixedDecimal, FixedDecimal)> = BTreeMap::new();

    for fill in fills.iter_mut() {
        let sym = canonicalize_symbol(&fill.symbol);
        let mult = fill.asset_type.contract_multiplier();
        let (cur_qty, cur_avg) = positions
            .get(&sym)
            .copied()
            .unwrap_or((FixedDecimal::ZERO, FixedDecimal::ZERO));

        match fill.side {
            OrderSide::Buy => {
                if cur_qty.is_negative() {
                    let abs_short = cur_qty.abs().unwrap_or(FixedDecimal::ZERO);
                    let cover_qty = fill.quantity.min(abs_short);
                    if fill.realized_pnl.is_zero()
                        && cover_qty.is_positive()
                        && cur_avg.is_positive()
                    {
                        if let Ok(pnl) = cur_avg
                            .checked_sub(fill.fill_price)
                            .and_then(|diff| diff.checked_mul(cover_qty))
                            .and_then(|v| v.checked_mul(mult))
                        {
                            fill.realized_pnl = pnl;
                        }
                    }
                    let new_qty = cur_qty
                        .checked_add(fill.quantity)
                        .unwrap_or(FixedDecimal::ZERO);
                    let new_avg = if new_qty.is_positive() {
                        fill.fill_price
                    } else if new_qty.is_zero() {
                        FixedDecimal::ZERO
                    } else {
                        cur_avg
                    };
                    positions.insert(sym, (new_qty, new_avg));
                } else {
                    let new_qty = cur_qty.checked_add(fill.quantity).unwrap_or(fill.quantity);
                    let new_avg = if cur_qty.is_zero() {
                        fill.fill_price
                    } else if new_qty.is_positive() {
                        cur_qty
                            .checked_mul(cur_avg)
                            .and_then(|a| {
                                fill.quantity
                                    .checked_mul(fill.fill_price)
                                    .and_then(|b| a.checked_add(b))
                            })
                            .and_then(|tot| tot.checked_div(new_qty))
                            .unwrap_or(fill.fill_price)
                    } else {
                        FixedDecimal::ZERO
                    };
                    positions.insert(sym, (new_qty, new_avg));
                }
            }
            OrderSide::Sell => {
                if cur_qty.is_positive() {
                    let close_qty = fill.quantity.min(cur_qty);
                    if fill.realized_pnl.is_zero()
                        && close_qty.is_positive()
                        && cur_avg.is_positive()
                    {
                        if let Ok(pnl) = fill
                            .fill_price
                            .checked_sub(cur_avg)
                            .and_then(|diff| diff.checked_mul(close_qty))
                            .and_then(|v| v.checked_mul(mult))
                        {
                            fill.realized_pnl = pnl;
                        }
                    }
                    let new_qty = cur_qty
                        .checked_sub(fill.quantity)
                        .unwrap_or(FixedDecimal::ZERO);
                    let new_avg = if new_qty.is_negative() {
                        fill.fill_price
                    } else if new_qty.is_zero() {
                        FixedDecimal::ZERO
                    } else {
                        cur_avg
                    };
                    positions.insert(sym, (new_qty, new_avg));
                } else {
                    let abs_short = cur_qty.abs().unwrap_or(FixedDecimal::ZERO);
                    let new_abs = abs_short
                        .checked_add(fill.quantity)
                        .unwrap_or(fill.quantity);
                    let new_avg = if abs_short.is_zero() {
                        fill.fill_price
                    } else if new_abs.is_positive() {
                        abs_short
                            .checked_mul(cur_avg)
                            .and_then(|a| {
                                fill.quantity
                                    .checked_mul(fill.fill_price)
                                    .and_then(|b| a.checked_add(b))
                            })
                            .and_then(|tot| tot.checked_div(new_abs))
                            .unwrap_or(fill.fill_price)
                    } else {
                        FixedDecimal::ZERO
                    };
                    let new_qty = new_abs.neg().unwrap_or(FixedDecimal::ZERO);
                    positions.insert(sym, (new_qty, new_avg));
                }
            }
        }
    }
}

/// Fail-closed Alpaca decimal parser (P1-6): supports scientific notation via
/// `FixedDecimal::from_str_rounded`, rejects corrupt non-empty values instead of silently returning `0`.
pub fn parse_alpaca_decimal(field: &str, raw: &str) -> Result<FixedDecimal, BrokerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(FixedDecimal::ZERO);
    }
    FixedDecimal::from_str_rounded(trimmed).map_err(|e| {
        BrokerError::OrderRejected(format!(
            "invalid Alpaca decimal for `{field}` (`{trimmed}`): {e}"
        ))
    })
}

pub(crate) fn parse_optional_decimal(
    field: &str,
    raw: Option<&str>,
) -> Result<Option<FixedDecimal>, BrokerError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(s) => Ok(Some(parse_alpaca_decimal(field, s)?)),
    }
}

pub(crate) fn parse_optional_positive_decimal(
    field: &str,
    raw: Option<&str>,
) -> Result<Option<FixedDecimal>, BrokerError> {
    Ok(parse_optional_decimal(field, raw)?.filter(|d| d.is_positive()))
}

pub(crate) fn asset_type_from_class(asset_class: Option<&AssetClass>) -> AssetType {
    if matches!(asset_class, Some(AssetClass::UsOption)) {
        AssetType::Option
    } else {
        AssetType::Equity
    }
}

pub(crate) fn parse_alpaca_side(side: &str) -> Option<OrderSide> {
    match side.trim().to_ascii_lowercase().as_str() {
        "buy" => Some(OrderSide::Buy),
        "sell" | "sell_short" | "sell_short_exempt" => Some(OrderSide::Sell),
        _ => None,
    }
}

pub(crate) fn parse_alpaca_order_type(order_type: &str) -> OrderType {
    match order_type.trim().to_ascii_lowercase().as_str() {
        "limit" => OrderType::Limit,
        "stop_limit" => OrderType::StopLimit,
        "market" => OrderType::Market,
        "stop" | "trailing_stop" => OrderType::Stop,
        _ => OrderType::Limit,
    }
}

fn parse_wire_time_in_force(raw: &str) -> Result<TimeInForce, BrokerError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "day" => Ok(TimeInForce::Day),
        "gtc" => Ok(TimeInForce::Gtc),
        "opg" => Ok(TimeInForce::Opg),
        "cls" => Ok(TimeInForce::Cls),
        "ioc" => Ok(TimeInForce::Ioc),
        "fok" => Ok(TimeInForce::Fok),
        other => Err(BrokerError::OrderRejected(format!(
            "unsupported Alpaca time_in_force `{other}`"
        ))),
    }
}

pub(crate) fn format_opt_dt(dt: Option<DateTime<Utc>>) -> Option<String> {
    dt.map(|t| t.to_rfc3339())
}

fn alpaca_order_to_status_snapshot(o: Order) -> Result<OrderStatusSnapshot, BrokerError> {
    let quantity = parse_optional_positive_decimal("order.qty", o.qty.as_deref())?
        .unwrap_or(FixedDecimal::ZERO);
    let filled_quantity =
        parse_alpaca_decimal("order.filled_qty", o.filled_qty.as_deref().unwrap_or(""))?;
    let filled_avg_price = parse_optional_positive_decimal(
        "order.filled_avg_price",
        o.filled_avg_price.as_deref(),
    )?;
    let reported = o.filled_qty.as_deref().is_some_and(|v| !v.trim().is_empty());
    OrderStatusSnapshot {
        broker_order_ref: o.id,
        client_order_id: o.client_order_id,
        symbol: canonicalize_symbol(&o.symbol),
        status: o.status,
        quantity,
        filled_quantity,
        filled_avg_price,
        filled_at_utc: format_opt_dt(o.filled_at),
    }.checked(reported)
}

fn resolve_option_metadata(
    symbol: &str,
    asset_type: AssetType,
) -> (Option<String>, Option<FixedDecimal>, Option<String>) {
    if asset_type != AssetType::Option {
        return (None, None, None);
    }
    match parse_occ_option_symbol(symbol) {
        Some((ot, st, exp)) => (Some(ot), Some(st), Some(exp)),
        None => (None, None, None),
    }
}

/// Parses an OCC option symbol (e.g. `NVDA260619C00150000`) into
/// `(underlying_root, option_type, strike, expiration_yyyy_mm_dd)` using `alpaca-markets`.
pub fn parse_occ_option_symbol_full(
    symbol: &str,
) -> Option<(String, String, FixedDecimal, String)> {
    let parsed = alpaca_markets::parse_occ_option_symbol(symbol).ok()?;
    let strike_nanos = i128::from(parsed.strike_mills).checked_mul(1_000_000)?;
    let strike = FixedDecimal::from_scaled_nanos(strike_nanos);
    if !strike.is_positive() {
        return None;
    }
    Some((
        parsed.raw_root,
        parsed.option_type,
        strike,
        parsed.expiration,
    ))
}

/// Parses an OCC option symbol (e.g. `NVDA260619C00150000`) into
/// `(option_type, strike, expiration_yyyy_mm_dd)`.
pub fn parse_occ_option_symbol(symbol: &str) -> Option<(String, FixedDecimal, String)> {
    parse_occ_option_symbol_full(symbol).map(|(_, ot, st, exp)| (ot, st, exp))
}

fn resolve_asset_overnight_tradable(raw: &Asset, canonical_sym: &str) -> bool {
    let is_option = raw.asset_class == AssetClass::UsOption
        || parse_occ_option_symbol_full(canonical_sym).is_some();
    let has_overnight_halted = raw
        .attributes
        .iter()
        .any(|a| a.trim().eq_ignore_ascii_case("overnight_halted"));
    if is_option || !raw.tradable || has_overnight_halted {
        return false;
    }
    if raw.is_overnight_tradable() {
        return true;
    }
    match raw.overnight_tradable {
        Some(explicit) => explicit,
        None => raw.attributes.iter().any(|a| {
            let low = a.trim().to_ascii_lowercase();
            low == "overnight_tradable" || low == "24_5" || low == "overnight"
        }),
    }
}

#[async_trait]
impl Broker for AlpacaBroker {
    async fn get_account_snapshot(&self) -> Result<AccountSnapshot, BrokerError> {
        let acct = self.retry_get(|| self.client.get_account()).await?;
        self.verify_account_health(&acct)?;
        let raw_positions = self.retry_get(|| self.client.list_positions()).await?;

        let equity_nav = parse_alpaca_decimal("account.equity", &acct.equity)?;
        let cash = parse_alpaca_decimal("account.cash", &acct.cash)?;
        let buying_power = parse_alpaca_decimal("account.buying_power", &acct.buying_power)?;
        let last_equity = parse_alpaca_decimal(
            "account.last_equity",
            acct.last_equity.as_deref().unwrap_or(""),
        )?;
        let non_marginable_buying_power = parse_optional_decimal(
            "account.non_marginable_buying_power",
            acct.non_marginable_buying_power.as_deref(),
        )?;
        let multiplier =
            parse_optional_decimal("account.multiplier", Some(acct.multiplier.as_str()))?;

        let mut unrealized_pnl = FixedDecimal::ZERO;
        let mut positions = Vec::with_capacity(raw_positions.len());

        for p in raw_positions {
            let asset_type = asset_type_from_class(Some(&p.asset_class));
            let symbol_up = canonicalize_symbol(&p.symbol);
            let (option_type, strike, expiration) = resolve_option_metadata(&symbol_up, asset_type);
            let upl = parse_alpaca_decimal(
                "position.unrealized_pl",
                p.unrealized_pl.as_deref().unwrap_or(""),
            )?;
            unrealized_pnl = unrealized_pnl.checked_add(upl).unwrap_or(unrealized_pnl);
            positions.push(PositionSnapshot {
                symbol: symbol_up,
                asset_type,
                quantity: parse_alpaca_decimal("position.qty", &p.qty)?,
                avg_cost: parse_alpaca_decimal("position.avg_entry_price", &p.avg_entry_price)?,
                mark_price: parse_alpaca_decimal(
                    "position.current_price",
                    p.current_price.as_deref().unwrap_or(""),
                )?,
                market_value: parse_alpaca_decimal(
                    "position.market_value",
                    p.market_value.as_deref().unwrap_or(""),
                )?,
                unrealized_pnl: upl,
                option_type,
                strike,
                expiration,
            });
        }

        let roi_pct = if last_equity.is_positive() {
            equity_nav
                .checked_sub(last_equity)
                .and_then(|d| FixedDecimal::pct_points(d, last_equity))
                .unwrap_or(FixedDecimal::ZERO)
        } else {
            FixedDecimal::ZERO
        };

        let drawdown_pct = if last_equity.is_positive() && equity_nav < last_equity {
            last_equity
                .checked_sub(equity_nav)
                .and_then(|loss| FixedDecimal::pct_points(loss, last_equity))
                .unwrap_or(FixedDecimal::ZERO)
        } else {
            FixedDecimal::ZERO
        };

        let daytrade_count = u32::try_from(acct.daytrade_count.max(0)).unwrap_or(u32::MAX);

        Ok(AccountSnapshot {
            as_of_utc: Utc::now().to_rfc3339(),
            equity_nav,
            cash,
            buying_power,
            realized_pnl: FixedDecimal::ZERO,
            unrealized_pnl,
            roi_pct,
            drawdown_pct,
            positions,
            account_number: (!acct.account_number.trim().is_empty())
                .then(|| acct.account_number.trim().to_string()),
            account_status: acct.status.trim().to_ascii_uppercase(),
            last_equity,
            non_marginable_buying_power,
            trading_blocked: acct.trading_blocked,
            account_blocked: acct.account_blocked,
            transfers_blocked: acct.transfers_blocked,
            trade_suspended_by_user: acct.trade_suspended_by_user,
            shorting_enabled: acct.shorting_enabled,
            pattern_day_trader: acct.pattern_day_trader,
            daytrade_count,
            options_trading_level: acct.options_trading_level,
            multiplier,
            currency: if acct.currency.trim().is_empty() {
                "USD".to_string()
            } else {
                acct.currency.trim().to_ascii_uppercase()
            },
        })
    }

    async fn list_open_orders(&self) -> Result<Vec<OpenOrder>, BrokerError> {
        use crate::broker::alpaca_bracket::{
            backfill_parent_order_ids, collect_orphan_bracket_symbols,
            collect_recovered_bracket_legs, flatten_open_order_tree, is_raw_bracket_parent_wire,
            scan_open_order_tree, symbol_needs_crowding_retry, OpenOrderScan,
            CLOSED_BRACKET_RECOVERY_LIMIT, CLOSED_BRACKET_SYMBOL_CHUNK,
        };

        let raw_orders = self
            .fetch_paginated_orders_with_nested(QueryOrderStatus::Open, None, true)
            .await?;

        let mut scan = OpenOrderScan::default();
        for ord in &raw_orders {
            scan_open_order_tree(ord, false, &mut scan);
        }

        let mut out = Vec::with_capacity(raw_orders.len());
        flatten_open_order_tree(&raw_orders, &mut out)?;

        let orphan_syms = collect_orphan_bracket_symbols(&scan);
        if !orphan_syms.is_empty() {
            let mut parent_backfills = BTreeMap::new();
            for chunk in orphan_syms.chunks(CLOSED_BRACKET_SYMBOL_CHUNK) {
                let closed_params = ListOrdersParams {
                    status: QueryOrderStatus::Closed,
                    limit: CLOSED_BRACKET_RECOVERY_LIMIT,
                    after: None,
                    until: None,
                    direction: Some("desc".to_string()),
                    nested: true,
                    symbols: chunk.to_vec(),
                };
                let raw_closed = self
                    .retry_get(|| self.client.list_orders(&closed_params))
                    .await?;
                let raw_len = raw_closed.len();
                let bracket_parents: Vec<Order> = raw_closed
                    .into_iter()
                    .filter(is_raw_bracket_parent_wire)
                    .collect();
                out.extend(collect_recovered_bracket_legs(
                    &bracket_parents,
                    &mut scan,
                    &mut parent_backfills,
                )?);

                if raw_len >= usize::from(CLOSED_BRACKET_RECOVERY_LIMIT) && chunk.len() > 1 {
                    for sym in chunk {
                        if symbol_needs_crowding_retry(&scan, sym) {
                            let single_params = ListOrdersParams {
                                status: QueryOrderStatus::Closed,
                                limit: CLOSED_BRACKET_RECOVERY_LIMIT,
                                after: None,
                                until: None,
                                direction: Some("desc".to_string()),
                                nested: true,
                                symbols: vec![sym.clone()],
                            };
                            let single_raw = self
                                .retry_get(|| self.client.list_orders(&single_params))
                                .await?;
                            let single_parents: Vec<Order> = single_raw
                                .into_iter()
                                .filter(is_raw_bracket_parent_wire)
                                .collect();
                            out.extend(collect_recovered_bracket_legs(
                                &single_parents,
                                &mut scan,
                                &mut parent_backfills,
                            )?);
                        }
                    }
                }
            }
            if !parent_backfills.is_empty() {
                backfill_parent_order_ids(&mut out, &parent_backfills);
            }
        }
        Ok(out)
    }

    async fn cancel_order(&self, broker_order_ref: &str) -> Result<(), BrokerError> {
        let clean = broker_order_ref.trim();
        if clean.is_empty() {
            return Ok(());
        }
        self.client
            .cancel_order(clean)
            .await
            .map_err(map_alpaca_error)
    }

    async fn replace_order(
        &self,
        broker_order_ref: &str,
        req: &ReplaceOrderRequest,
    ) -> Result<OrderStatusSnapshot, BrokerError> {
        let clean = broker_order_ref.trim();
        if clean.is_empty() {
            return Err(BrokerError::OrderRejected(
                "Alpaca replace_order requires a non-empty broker_order_ref".into(),
            ));
        }
        if let (Some(lim), Some(sl_lim)) = (req.limit_price, req.stop_limit_price) {
            if lim != sl_lim {
                return Err(BrokerError::OrderRejected(
                    "Alpaca replace_order cannot specify both limit_price and a distinct stop_limit_price".into(),
                ));
            }
        }
        let time_in_force = match req
            .time_in_force
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            None => None,
            Some(raw) => Some(parse_wire_time_in_force(raw)?),
        };
        let client_order_id = req
            .client_order_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref cid) = client_order_id {
            if cid.len() > 48 {
                return Err(BrokerError::OrderRejected(format!(
                    "Alpaca replace_order client_order_id length {} exceeds 48-character wire limit",
                    cid.len()
                )));
            }
        }
        let effective_limit = req.limit_price.or(req.stop_limit_price);
        let wire_req = WireReplaceOrderRequest {
            qty: req.quantity.map(|d| d.to_string()),
            time_in_force,
            limit_price: effective_limit.map(|d| d.to_string()),
            stop_price: req.stop_price.map(|d| d.to_string()),
            trail: req.trail.map(|d| d.to_string()),
            client_order_id,
        };
        let replaced = self
            .client
            .replace_order(clean, &wire_req)
            .await
            .map_err(map_alpaca_error)?;
        alpaca_order_to_status_snapshot(replaced)
    }

    async fn lookup_submission(
        &self,
        client_order_id: &str,
    ) -> Result<(OrderStatusSnapshot, OrderSide), BrokerError> {
        let order = self.get_order_by_client_order_id(client_order_id).await?;
        let side = parse_alpaca_side(&order.side).ok_or_else(|| BrokerError::OrderRejected("missing order side".into()))?;
        Ok((alpaca_order_to_status_snapshot(order)?, side))
    }

    async fn get_order_status(
        &self,
        broker_order_ref: &str,
    ) -> Result<OrderStatusSnapshot, BrokerError> {
        let o = self.get_order(broker_order_ref).await?;
        alpaca_order_to_status_snapshot(o)
    }

    async fn get_market_clock(&self) -> Result<MarketClock, BrokerError> {
        let raw = self.retry_get(|| self.client.get_clock()).await?;
        let now_fallback = Utc::now();
        let ts_str = if raw.timestamp.trim().is_empty() {
            now_fallback.to_rfc3339()
        } else {
            raw.timestamp
        };
        let clock_dt = DateTime::parse_from_rfc3339(ts_str.trim())
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or(now_fallback);
        let next_open = raw.next_open.unwrap_or_default();
        let next_close = raw.next_close.unwrap_or_default();
        let raw_clock = MarketClock {
            timestamp_utc: ts_str.clone(),
            is_open: raw.is_open,
            next_open_utc: next_open.clone(),
            next_close_utc: next_close.clone(),
            session_phase: String::new(),
            can_trade_equities: false,
            can_trade_options: false,
            is_extended_hours: false,
            schedule_mode: String::new(),
        };
        let effective_mode = resolve_effective_schedule_mode(self.schedule_mode, Some(&raw_clock));
        let session = infer_us_market_session_with_mode(clock_dt, Some(&raw_clock), effective_mode);
        Ok(MarketClock {
            timestamp_utc: ts_str,
            is_open: raw.is_open || session == MarketSession::Regular,
            next_open_utc: next_open,
            next_close_utc: next_close,
            session_phase: session.as_phase_str().to_string(),
            can_trade_equities: session.can_trade_equities(),
            can_trade_options: session.can_trade_options(),
            is_extended_hours: session.is_extended_hours(),
            schedule_mode: effective_mode.as_str().to_string(),
        })
    }

    async fn get_asset_spec(&self, symbol: &str) -> Result<AssetSpec, BrokerError> {
        let clean = to_alpaca_symbol(symbol);
        let lookup_sym = parse_occ_option_symbol_full(&clean)
            .map(|(root, _, _, _)| to_alpaca_symbol(&root))
            .unwrap_or_else(|| clean.clone());
        let raw = self
            .retry_get(|| self.client.get_asset(&lookup_sym))
            .await?;
        let canonical_sym = if raw.symbol.trim().is_empty() {
            canonicalize_symbol(&lookup_sym)
        } else {
            canonicalize_symbol(&raw.symbol)
        };
        let overnight_tradable = resolve_asset_overnight_tradable(&raw, &canonical_sym);
        Ok(AssetSpec {
            symbol: canonical_sym,
            status: raw.status,
            tradable: raw.tradable,
            marginable: raw.marginable,
            shortable: raw.shortable,
            easy_to_borrow: raw.easy_to_borrow,
            fractionable: raw.fractionable,
            asset_class: raw.asset_class.as_str().to_string(),
            name: raw.name,
            overnight_tradable,
        })
    }

    async fn get_daily_order_stats(
        &self,
        session_start_utc: &str,
    ) -> Result<DailyOrderStats, BrokerError> {
        let raw_orders = self
            .fetch_paginated_orders(QueryOrderStatus::All, Some(session_start_utc))
            .await?;
        let mut orders_submitted_today = 0usize;
        let mut gross_notional_today_usd = FixedDecimal::ZERO;
        for o in raw_orders {
            let st = o.status.trim().to_ascii_lowercase();
            if matches!(st.as_str(), "rejected" | "suspended") {
                continue;
            }
            orders_submitted_today += 1;
            let asset_type = asset_type_from_class(o.asset_class.as_ref());
            let mult = asset_type.contract_multiplier();
            let filled_q =
                parse_alpaca_decimal("order.filled_qty", o.filled_qty.as_deref().unwrap_or(""))
                    .unwrap_or(FixedDecimal::ZERO);
            let ord_notional = if filled_q.is_positive() {
                parse_optional_positive_decimal(
                    "order.filled_avg_price",
                    o.filled_avg_price.as_deref(),
                )
                .ok()
                .flatten()
                .and_then(|px| {
                    filled_q
                        .checked_mul(px)
                        .and_then(|v| v.checked_mul(mult))
                        .ok()
                })
            } else {
                parse_optional_positive_decimal("order.notional", o.notional.as_deref())
                    .ok()
                    .flatten()
                    .or_else(|| {
                        let qty = parse_optional_positive_decimal("order.qty", o.qty.as_deref())
                            .ok()
                            .flatten()?;
                        let px = parse_optional_positive_decimal(
                            "order.limit_price",
                            o.limit_price.as_deref(),
                        )
                        .ok()
                        .flatten()?;
                        qty.checked_mul(px).and_then(|v| v.checked_mul(mult)).ok()
                    })
            };
            if let Some(n) = ord_notional.filter(|n| n.is_positive()) {
                gross_notional_today_usd = gross_notional_today_usd
                    .checked_add(n)
                    .unwrap_or(gross_notional_today_usd);
            }
        }
        Ok(DailyOrderStats {
            orders_submitted_today,
            gross_notional_today_usd,
        })
    }

    async fn list_recent_fills(
        &self,
        agent_order_prefix: Option<&str>,
    ) -> Result<Vec<BrokerFill>, BrokerError> {
        let raw_orders = self
            .fetch_paginated_orders(QueryOrderStatus::Closed, None)
            .await?;
        let synced_guard = self.synced_fill_ids.lock().await;
        let mut fills = Vec::new();
        for o in raw_orders {
            let order_id = o.id.trim();
            if order_id.is_empty() {
                continue;
            }
            if let Some(prefix) = agent_order_prefix.filter(|p| !p.is_empty()) {
                if !is_agent_owned_client_order_id(&o.client_order_id, prefix) {
                    continue;
                }
            }
            let status_lower = o.status.trim().to_ascii_lowercase();
            if !matches!(
                status_lower.as_str(),
                "filled" | "canceled" | "cancelled" | "expired" | "done_for_day"
            ) {
                continue;
            }
            let filled_qty =
                parse_alpaca_decimal("order.filled_qty", o.filled_qty.as_deref().unwrap_or(""))?;
            if !filled_qty.is_positive() {
                continue;
            }
            let client_fill_id = format!("alpaca-{order_id}");
            if synced_guard.contains(&client_fill_id) {
                continue;
            }
            let symbol = canonicalize_symbol(&o.symbol);
            if symbol.is_empty() {
                continue;
            }
            let Some(side) = parse_alpaca_side(&o.side) else {
                continue;
            };
            let Some(fill_price) = parse_optional_positive_decimal(
                "order.filled_avg_price",
                o.filled_avg_price.as_deref(),
            )?
            else {
                tracing::warn!(
                    order_id = %order_id,
                    symbol = %symbol,
                    filled_qty = %filled_qty,
                    "skipping closed Alpaca order with filled_qty > 0 but missing positive filled_avg_price"
                );
                continue;
            };
            let asset_type = asset_type_from_class(o.asset_class.as_ref());
            let order_type = parse_alpaca_order_type(&o.order_type);
            let notional = match filled_qty
                .checked_mul(fill_price)
                .and_then(|v| v.checked_mul(asset_type.contract_multiplier()))
            {
                Ok(n) if n.is_positive() => n,
                _ => continue,
            };
            let (option_type, strike, expiration) = resolve_option_metadata(&symbol, asset_type);
            let executed_at_utc = format_opt_dt(
                o.filled_at
                    .or(o.updated_at)
                    .or(o.submitted_at)
                    .or(o.created_at),
            )
            .unwrap_or_else(|| Utc::now().to_rfc3339());
            let rationale = format!(
                "Synced Alpaca {} fill ({}): {} {} @ {}",
                order_type.as_wire_str(),
                status_lower,
                side.as_wire_str(),
                symbol,
                fill_price
            );
            fills.push(BrokerFill {
                client_fill_id,
                broker_order_ref: order_id.to_string(),
                symbol,
                asset_type,
                side,
                order_type,
                quantity: filled_qty,
                fill_price,
                notional,
                fee: FixedDecimal::ZERO,
                realized_pnl: FixedDecimal::ZERO,
                option_type,
                strike,
                expiration,
                executed_at_utc,
                rationale,
            });
        }
        if agent_order_prefix.is_none() {
            let known_order_ids: HashSet<String> =
                fills.iter().map(|f| f.broker_order_ref.clone()).collect();
            if let Ok(extra) = self
                .fetch_fill_activities_fallback(&known_order_ids, &synced_guard)
                .await
            {
                fills.extend(extra);
            }
        }
        drop(synced_guard);
        compute_chronological_realized_pnl(&mut fills);
        Ok(fills)
    }

    async fn list_fills_for_wash_sale(&self) -> Result<Vec<BrokerFill>, BrokerError> {
        let raw_orders = self
            .fetch_paginated_orders(QueryOrderStatus::Closed, None)
            .await?;
        let mut fills = Vec::new();
        for o in raw_orders {
            let order_id = o.id.trim();
            if order_id.is_empty() {
                continue;
            }
            let status_lower = o.status.trim().to_ascii_lowercase();
            if !matches!(
                status_lower.as_str(),
                "filled" | "canceled" | "cancelled" | "expired" | "done_for_day"
            ) {
                continue;
            }
            let filled_qty =
                parse_alpaca_decimal("order.filled_qty", o.filled_qty.as_deref().unwrap_or(""))?;
            if !filled_qty.is_positive() {
                continue;
            }
            let symbol = canonicalize_symbol(&o.symbol);
            if symbol.is_empty() {
                continue;
            }
            let Some(side) = parse_alpaca_side(&o.side) else {
                continue;
            };
            let Some(fill_price) = parse_optional_positive_decimal(
                "order.filled_avg_price",
                o.filled_avg_price.as_deref(),
            )?
            else {
                continue;
            };
            let asset_type = asset_type_from_class(o.asset_class.as_ref());
            let order_type = parse_alpaca_order_type(&o.order_type);
            let notional = match filled_qty
                .checked_mul(fill_price)
                .and_then(|v| v.checked_mul(asset_type.contract_multiplier()))
            {
                Ok(n) if n.is_positive() => n,
                _ => continue,
            };
            let (option_type, strike, expiration) = resolve_option_metadata(&symbol, asset_type);
            let executed_at_utc = format_opt_dt(
                o.filled_at
                    .or(o.updated_at)
                    .or(o.submitted_at)
                    .or(o.created_at),
            )
            .unwrap_or_else(|| Utc::now().to_rfc3339());
            fills.push(BrokerFill {
                client_fill_id: format!("alpaca-{order_id}"),
                broker_order_ref: order_id.to_string(),
                symbol,
                asset_type,
                side,
                order_type,
                quantity: filled_qty,
                fill_price,
                notional,
                fee: FixedDecimal::ZERO,
                realized_pnl: FixedDecimal::ZERO,
                option_type,
                strike,
                expiration,
                executed_at_utc,
                rationale: String::new(),
            });
        }
        Ok(fills)
    }

    async fn mark_fills_synced(&self, client_fill_ids: &[String]) {
        if client_fill_ids.is_empty() {
            return;
        }
        let mut guard = self.synced_fill_ids.lock().await;
        for id in client_fill_ids {
            let trimmed = id.trim();
            if !trimmed.is_empty() {
                guard.insert(trimmed.to_string());
            }
        }
    }

    async fn get_latest_quotes(
        &self,
        symbols: &[String],
    ) -> Result<BTreeMap<String, LiveQuote>, BrokerError> {
        if !self.has_data_endpoint {
            return Ok(BTreeMap::new());
        }
        let equity_syms: Vec<String> = symbols
            .iter()
            .map(|s| to_alpaca_symbol(s))
            .filter(|s| !s.is_empty() && parse_occ_option_symbol_full(s).is_none())
            .collect();
        if equity_syms.is_empty() {
            return Ok(BTreeMap::new());
        }

        let mut out = BTreeMap::new();
        for chunk in equity_syms.chunks(25) {
            let refs: Vec<&str> = chunk.iter().map(String::as_str).collect();
            let quotes = match self.client.get_stock_latest_quotes(&refs, None).await {
                Ok(q) => q,
                Err(err) => {
                    tracing::debug!(
                        error = %err,
                        "Alpaca latest quotes endpoint unavailable; falling back to platform quotes"
                    );
                    continue;
                }
            };
            for (sym, q) in quotes {
                let sym_up = canonicalize_symbol(&sym);
                let bid_price = FixedDecimal::from_f64_checked(q.bid_price)
                    .ok()
                    .filter(|p| p.is_positive());
                let ask_price = FixedDecimal::from_f64_checked(q.ask_price)
                    .ok()
                    .filter(|p| p.is_positive());
                let timestamp_utc = Some(q.timestamp.to_rfc3339());
                if bid_price.is_none() && ask_price.is_none() {
                    continue;
                }
                let last_price = match (bid_price, ask_price) {
                    (Some(b), Some(a)) if a >= b => {
                        let two = FixedDecimal::from_i64(2).unwrap();
                        b.checked_add(a).and_then(|s| s.checked_div(two)).ok()
                    }
                    (Some(b), None) => Some(b),
                    (None, Some(a)) => Some(a),
                    _ => None,
                };
                out.insert(
                    sym_up.clone(),
                    LiveQuote {
                        symbol: sym_up,
                        bid_price,
                        ask_price,
                        last_price,
                        timestamp_utc,
                    },
                );
            }
        }
        Ok(out)
    }

    async fn submit_order(
        &self,
        order: &OrderIntent,
        _spot_price: Option<FixedDecimal>,
    ) -> Result<OrderSubmission, BrokerError> {
        let side = match order.side {
            OrderSide::Buy => WireOrderSide::Buy,
            OrderSide::Sell => WireOrderSide::Sell,
        };
        let order_type = match order.order_type {
            OrderType::Limit => WireOrderType::Limit,
            OrderType::StopLimit => WireOrderType::StopLimit,
            OrderType::Market => WireOrderType::Market,
            OrderType::Stop => WireOrderType::Stop,
        };
        let default_tif = if order.order_class == Some(crate::risk::OrderClass::Bracket) {
            "gtc"
        } else {
            "day"
        };
        let tif_str = order
            .time_in_force
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_tif);
        let time_in_force = parse_wire_time_in_force(tif_str)?;
        let order_class = order
            .order_class
            .filter(|c| *c != crate::risk::OrderClass::Simple)
            .map(|c| match c {
                crate::risk::OrderClass::Simple => WireOrderClass::Simple,
                crate::risk::OrderClass::Bracket => WireOrderClass::Bracket,
                crate::risk::OrderClass::Oco => WireOrderClass::Oco,
                crate::risk::OrderClass::Oto => WireOrderClass::Oto,
            });
        let alpaca_symbol = to_alpaca_symbol(&order.symbol);
        let attach_wire_legs = order_class.is_some();

        let client_order_id = Some(order.client_order_id.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let req = CreateOrderRequest {
            symbol: alpaca_symbol.clone(),
            qty: Some(order.quantity.to_string()),
            notional: None,
            side,
            order_type,
            time_in_force,
            limit_price: order.limit_price.map(|p| p.to_string()),
            stop_price: order.stop_price.map(|p| p.to_string()),
            trail_price: None,
            trail_percent: None,
            extended_hours: order.extended_hours.then_some(true),
            client_order_id: client_order_id.clone(),
            order_class,
            take_profit: if attach_wire_legs {
                order.take_profit_price.map(|tp| TakeProfitSpec {
                    limit_price: tp.to_string(),
                })
            } else {
                None
            },
            stop_loss: if attach_wire_legs {
                order.stop_loss_price.map(|sl| StopLossSpec {
                    stop_price: sl.to_string(),
                    limit_price: order.stop_loss_limit_price.map(|p| p.to_string()),
                })
            } else {
                None
            },
            position_intent: order.position_intent.map(|pi| match pi {
                crate::risk::PositionIntentKind::BuyToOpen => WirePositionIntent::BuyToOpen,
                crate::risk::PositionIntentKind::BuyToClose => WirePositionIntent::BuyToClose,
                crate::risk::PositionIntentKind::SellToOpen => WirePositionIntent::SellToOpen,
                crate::risk::PositionIntentKind::SellToClose => WirePositionIntent::SellToClose,
            }),
            prediction_market: false,
        };

        // Only an explicit rate limit allows a retry. A lookup can lag an accepted POST.
        let created: Order = match self.client.submit_order(&req).await {
            Ok(resp) => resp,
            Err(err @ AlpacaError::RateLimited { .. }) => {
                let Some(ref cid) = client_order_id else {
                    return Err(map_alpaca_error(err));
                };
                let (_, retry_after) = is_retryable_alpaca_error(&err);
                tokio::time::sleep(self.retry_backoff(0, retry_after)).await;
                match self.get_order_by_client_order_id(cid).await {
                    Ok(recovered) => recovered,
                    Err(BrokerError::HttpStatus { status: 404, .. }) => self
                        .client
                        .submit_order(&req)
                        .await
                        .map_err(|err| match err {
                            AlpacaError::Parse(_) => BrokerError::SubmissionUnknown,
                            other => map_alpaca_error(other),
                        })?,
                    Err(_) => return Err(map_alpaca_error(err)),
                }
            }
            Err(AlpacaError::Http(msg))
                if parse_http_status_from_msg(&msg).is_some_and(|s| s >= 500) =>
            {
                let Some(ref cid) = client_order_id else {
                    return Err(map_alpaca_error(AlpacaError::Http(msg)));
                };
                tokio::time::sleep(self.retry_backoff(0, None)).await;
                match self.get_order_by_client_order_id(cid).await {
                    Ok(recovered) => recovered,
                    Err(_) => return Err(map_alpaca_error(AlpacaError::Http(msg))),
                }
            }
            Err(AlpacaError::Parse(_)) => return Err(BrokerError::SubmissionUnknown),
            Err(other) => return Err(map_alpaca_error(other)),
        };

        let created_status_lower = created.status.trim().to_ascii_lowercase();
        let is_created_terminal = matches!(
            created_status_lower.as_str(),
            "filled"
                | "rejected"
                | "canceled"
                | "cancelled"
                | "expired"
                | "suspended"
                | "done_for_day"
        );
        let final_order = if !is_created_terminal {
            tokio::time::sleep(Duration::from_millis(250)).await;
            self.get_order(&created.id).await.unwrap_or(created)
        } else {
            created
        };

        let verified = alpaca_order_to_status_snapshot(final_order.clone())
            .map_err(|_| BrokerError::SubmissionUnknown)?;
        verified.verified_submission()?;
        let status_lower = final_order.status.trim().to_ascii_lowercase();
        let is_final_terminal = matches!(
            status_lower.as_str(),
            "filled"
                | "rejected"
                | "canceled"
                | "cancelled"
                | "expired"
                | "suspended"
                | "done_for_day"
        );
        let filled_qty = verified.filled_quantity;
        let client_id = if final_order.client_order_id.is_empty() {
            order.client_order_id.clone()
        } else {
            final_order.client_order_id.clone()
        };

        if !is_final_terminal {
            return Ok(OrderSubmission::Pending {
                client_order_id: client_id,
                broker_order_ref: final_order.id,
                status: final_order.status,
            });
        }

        if !filled_qty.is_positive() {
            return Err(BrokerError::OrderRejected(format!(
                "Alpaca order {} for {} ended with status `{}` and 0 filled qty",
                final_order.id, order.symbol, final_order.status
            )));
        }

        let fill_price = verified.filled_avg_price.ok_or(BrokerError::SubmissionUnknown)?;
        let notional = filled_qty
            .checked_mul(fill_price)
            .and_then(|amount| amount.checked_mul(order.asset_type.contract_multiplier()))
            .map_err(|_| BrokerError::SubmissionUnknown)?;

        let client_fill_id = if final_order.id.trim().is_empty() {
            client_id
        } else {
            format!("alpaca-{}", final_order.id.trim())
        };

        let executed_at_utc = format_opt_dt(final_order.filled_at.or(final_order.updated_at))
            .unwrap_or_else(|| Utc::now().to_rfc3339());

        Ok(OrderSubmission::Filled(Box::new(BrokerFill {
            client_fill_id,
            broker_order_ref: final_order.id,
            symbol: alpaca_symbol,
            asset_type: order.asset_type,
            side: order.side,
            order_type: order.order_type,
            quantity: filled_qty,
            fill_price,
            notional,
            fee: FixedDecimal::ZERO,
            realized_pnl: FixedDecimal::ZERO,
            option_type: order.option_type.clone(),
            strike: order.strike,
            expiration: order.expiration.clone(),
            executed_at_utc,
            rationale: order.rationale.clone(),
        })))
    }

    async fn health_check(&self) -> Result<String, BrokerError> {
        let acct = self.retry_get(|| self.client.get_account()).await?;
        self.verify_account_health(&acct)?;
        let banner = if self.is_live {
            "[LIVE REAL-MONEY]"
        } else {
            "[PAPER]"
        };
        Ok(format!(
            "alpaca {banner} base_url={} status={} equity={} pdt={} daytrades={}",
            self.base_url, acct.status, acct.equity, acct.pattern_day_trader, acct.daytrade_count
        ))
    }

    fn capabilities(&self) -> crate::broker::BrokerCapabilities {
        crate::broker::BrokerCapabilities {
            supports_equities: true,
            supports_options: true,
            supports_short: true,
            supports_fractional: true,
            supports_extended_hours: true,
            supports_bracket_orders: true,
            supports_oco_orders: true,
            supports_replace: true,
            max_client_order_id_len: 48,
            dotted_share_class_symbols: true,
        }
    }

    fn format_symbol(&self, symbol: &str) -> String {
        to_alpaca_symbol(symbol)
    }

    fn validate_order_for_broker(
        &self,
        order: &OrderIntent,
        _snapshot: &AccountSnapshot,
    ) -> Result<(), String> {
        let sym = to_alpaca_symbol(&order.symbol);
        if sym.is_empty() {
            return Err("Alpaca order symbol cannot be empty".into());
        }
        if !order.quantity.is_positive() {
            return Err("Alpaca order quantity must be strictly positive".into());
        }
        let cid = order.client_order_id.trim();
        if cid.len() > 48 {
            return Err(format!(
                "Alpaca client_order_id length {} exceeds 48-character wire limit",
                cid.len()
            ));
        }
        let tif = order
            .time_in_force
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "day".to_string());
        if !matches!(tif.as_str(), "day" | "gtc" | "opg" | "cls" | "ioc" | "fok") {
            return Err(format!(
                "unsupported Alpaca time_in_force `{tif}` (expected day|gtc|opg|cls|ioc|fok)"
            ));
        }
        let is_fractional = order.quantity.scaled_nanos().rem_euclid(1_000_000_000) != 0;
        if is_fractional {
            if order.asset_type == AssetType::Option {
                return Err("Alpaca does not support fractional option contracts".into());
            }
            if order.extended_hours {
                return Err(
                    "Alpaca does not support fractional orders during extended hours".into(),
                );
            }
            if tif != "day" {
                return Err(format!(
                    "Alpaca fractional orders require time_in_force=day (got `{tif}`)"
                ));
            }
        }
        if order.extended_hours {
            if order.asset_type == AssetType::Option {
                return Err("Alpaca does not support extended-hours option orders".into());
            }
            if order
                .order_class
                .is_some_and(|c| c != crate::risk::OrderClass::Simple)
            {
                return Err(format!(
                    "Alpaca does not support extended_hours=true with order_class={}",
                    order
                        .order_class
                        .map(crate::risk::OrderClass::as_wire_str)
                        .unwrap_or("complex")
                ));
            }
            if order.order_type != OrderType::Limit {
                return Err("Alpaca extended-hours orders must use LIMIT order type".into());
            }
            if tif != "day" {
                return Err(format!(
                    "Alpaca extended-hours orders require time_in_force=day (got `{tif}`)"
                ));
            }
        }
        Ok(())
    }

    fn is_live(&self) -> bool {
        self.is_live
    }

    fn resolved_base_url(&self) -> Option<&str> {
        Some(&self.base_url)
    }

    fn name(&self) -> &'static str {
        if self.is_live {
            "alpaca_live"
        } else {
            "alpaca_paper"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alpaca_markets::Clock;

    #[test]
    fn canceled_order_requires_explicit_cumulative_fill() {
        let mut data = serde_json::json!({
            "id":"order", "client_order_id":"entry", "symbol":"SPY", "status":"canceled", "qty":"3"
        });
        let decode = |v: &serde_json::Value| {
            alpaca_order_to_status_snapshot(serde_json::from_value(v.clone()).unwrap())
        };
        assert!(decode(&data).is_err());
        data["filled_qty"] = " ".into();
        assert!(decode(&data).is_err());
        data["filled_qty"] = "0".into();
        assert!(decode(&data).unwrap().filled_quantity.is_zero());
        data["filled_at"] = "2026-12-01T19:00:00Z".into();
        assert!(decode(&data).is_err());
        data["filled_qty"] = "1".into();
        let status = decode(&data).unwrap();
        assert_eq!(status.filled_quantity, FixedDecimal::ONE);
        let unknown = status.verified_submission().unwrap_err();
        assert!(!crate::approvals::is_definitive_broker_rejection(&unknown));
        data["filled_avg_price"] = "100".into();
        decode(&data).unwrap().verified_submission().unwrap();
    }

    #[test]
    fn live_safety_four_lock_gate_covers_all_combinations() {
        assert_eq!(
            resolve_alpaca_endpoint(ExecutionEnv::Paper, true, false, false).unwrap(),
            (ALPACA_PAPER_BASE_URL, false)
        );
        assert_eq!(
            resolve_alpaca_endpoint(ExecutionEnv::Paper, true, true, true).unwrap(),
            (ALPACA_PAPER_BASE_URL, false)
        );
        assert_eq!(
            resolve_alpaca_endpoint(ExecutionEnv::Live, false, true, true).unwrap(),
            (ALPACA_LIVE_BASE_URL, true)
        );

        for (env, paper, allow, confirm) in [
            (ExecutionEnv::Paper, false, false, false),
            (ExecutionEnv::Paper, false, true, true),
            (ExecutionEnv::Live, true, false, false),
            (ExecutionEnv::Live, true, true, true),
            (ExecutionEnv::Live, false, false, false),
            (ExecutionEnv::Live, false, false, true),
            (ExecutionEnv::Live, false, true, false),
        ] {
            assert!(
                matches!(
                    resolve_alpaca_endpoint(env, paper, allow, confirm),
                    Err(BrokerError::LiveSafetyGateBlocked(_))
                ),
                "expected failure for ({env:?}, paper={paper}, allow={allow}, confirm={confirm})"
            );
        }
    }

    #[test]
    fn p0_8_strict_url_parse_blocks_trailing_dot_userinfo_and_arbitrary_hosts() {
        assert_eq!(
            resolve_alpaca_endpoint_with_base_override(
                ExecutionEnv::Paper,
                true,
                false,
                false,
                Some("https://paper-api.alpaca.markets"),
            )
            .unwrap(),
            (ALPACA_PAPER_BASE_URL.to_string(), false)
        );
        assert_eq!(
            resolve_alpaca_endpoint_with_base_override(
                ExecutionEnv::Paper,
                true,
                false,
                false,
                Some("http://127.0.0.1:18080"),
            )
            .unwrap(),
            ("http://127.0.0.1:18080".to_string(), false)
        );

        for bad_paper in [
            "https://api.alpaca.markets",
            "https://api.alpaca.markets.",
            "https://paper-api.alpaca.markets.",
            "https://paper@api.alpaca.markets",
            "http://127.0.0.1:80@api.alpaca.markets",
            "http://127.0.0.1:80@attacker.example",
            "https://attacker.example",
            "http://localhost.attacker.example:8080",
            "https://paper-api.alpaca.markets:8443",
            "https://paper-api.alpaca.markets/custom",
            "https://paper-api.alpaca.markets?foo=bar",
            "https://paper-api.alpaca.markets#frag",
        ] {
            assert!(
                matches!(
                    resolve_alpaca_endpoint_with_base_override(
                        ExecutionEnv::Paper,
                        true,
                        false,
                        false,
                        Some(bad_paper),
                    ),
                    Err(BrokerError::LiveSafetyGateBlocked(_))
                ),
                "expected paper override `{bad_paper}` to be REJECTED"
            );
        }

        assert_eq!(
            resolve_alpaca_endpoint_with_base_override(
                ExecutionEnv::Live,
                false,
                true,
                true,
                Some("https://api.alpaca.markets"),
            )
            .unwrap(),
            (ALPACA_LIVE_BASE_URL.to_string(), true)
        );
        for bad_live in [
            "http://127.0.0.1:18080",
            "https://paper-api.alpaca.markets",
            "https://api.alpaca.markets.",
            "https://user@api.alpaca.markets",
            "https://attacker.example",
        ] {
            assert!(
                matches!(
                    resolve_alpaca_endpoint_with_base_override(
                        ExecutionEnv::Live,
                        false,
                        true,
                        true,
                        Some(bad_live),
                    ),
                    Err(BrokerError::LiveSafetyGateBlocked(_))
                ),
                "expected live override `{bad_live}` to be REJECTED"
            );
        }
    }

    #[test]
    fn p0_9_key_prefix_and_account_health_strict_allowlist() {
        assert!(validate_alpaca_key_prefix("AKLIVE1234567890ABCD", false).is_err());
        assert!(validate_alpaca_key_prefix("PKPAPER1234567890ABC", true).is_err());
        assert!(validate_alpaca_key_prefix("PKPAPER1234567890ABC", false).is_ok());
        assert!(validate_alpaca_key_prefix("AKLIVE1234567890ABCD", true).is_ok());

        let paper_broker = AlpacaBroker::new(
            "PKTEST1234567890ABCD".into(),
            "SUPER_SECRET_ALPACA_KEY_999".into(),
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();

        let pending_acct: Account = serde_json::from_str(
            r#"{
                "account_number": "PA123456",
                "status": "APPROVAL_PENDING",
                "equity": "10000",
                "cash": "10000",
                "buying_power": "10000",
                "last_equity": "10000",
                "shorting_enabled": true,
                "currency": "USD"
            }"#,
        )
        .unwrap();
        assert!(paper_broker.verify_account_health(&pending_acct).is_err());

        let transfers_blocked = Account {
            status: "ACTIVE".into(),
            transfers_blocked: true,
            ..pending_acct
        };
        assert!(paper_broker
            .verify_account_health(&transfers_blocked)
            .is_err());

        let non_pa_acct = Account {
            account_number: "LIVE999999".into(),
            status: "ACTIVE".into(),
            transfers_blocked: false,
            ..transfers_blocked
        };
        assert!(paper_broker.verify_account_health(&non_pa_acct).is_err());

        let good_pa = Account {
            account_number: "PA123456".into(),
            ..non_pa_acct
        };
        assert!(paper_broker.verify_account_health(&good_pa).is_ok());
    }

    #[test]
    fn alpaca_debug_never_leaks_credentials_and_decimal_parser_fails_closed() {
        let broker = AlpacaBroker::new(
            "PKTEST1234567890ABCD".into(),
            "SUPER_SECRET_ALPACA_KEY_999".into(),
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let dbg = format!("{broker:?}");
        assert!(!dbg.contains("PKTEST1234567890ABCD"));
        assert!(!dbg.contains("SUPER_SECRET_ALPACA_KEY_999"));
        assert!(dbg.contains("[REDACTED]"));

        assert_eq!(
            parse_alpaca_decimal("qty", "1.5e-4").unwrap(),
            FixedDecimal::from_str_exact("0.00015").unwrap()
        );
        assert!(parse_alpaca_decimal("qty", "corrupt_nan").is_err());
    }

    #[test]
    fn parses_standard_occ_option_symbols() {
        let (root, ot, strike, exp) = parse_occ_option_symbol_full("NVDA260619C00150000").unwrap();
        assert_eq!(root, "NVDA");
        assert_eq!(ot, "CALL");
        assert_eq!(strike, FixedDecimal::from_str_exact("150").unwrap());
        assert_eq!(exp, "2026-06-19");

        let (ot2, strike2, exp2) = parse_occ_option_symbol("SPY261218P00552500").unwrap();
        assert_eq!(ot2, "PUT");
        assert_eq!(strike2, FixedDecimal::from_str_exact("552.5").unwrap());
        assert_eq!(exp2, "2026-12-18");

        assert!(parse_occ_option_symbol("NVDA").is_none());
    }

    #[test]
    fn alpaca_asset_and_clock_wire_handle_json_nulls_and_explicit_overnight_false() {
        let null_asset: Asset = serde_json::from_str(
            r#"{
                "symbol": "NVDA",
                "status": "active",
                "tradable": true,
                "overnight_tradable": null,
                "attributes": null
            }"#,
        )
        .expect("JSON nulls in Asset must deserialize cleanly");
        assert!(null_asset.overnight_tradable.is_none());
        assert!(null_asset.attributes.is_empty());

        let explicit_false: Asset = serde_json::from_str(
            r#"{
                "symbol": "FOO",
                "status": "active",
                "tradable": true,
                "class": "us_equity",
                "overnight_tradable": false,
                "attributes": ["overnight_tradable"]
            }"#,
        )
        .unwrap();
        assert_eq!(explicit_false.overnight_tradable, Some(false));
        assert!(!resolve_asset_overnight_tradable(&explicit_false, "FOO"));

        let null_clock: Clock = serde_json::from_str(
            r#"{
                "timestamp": "2026-12-07T02:41:50Z",
                "is_open": false,
                "next_open": "2026-12-07T14:30:00Z",
                "next_close": "2026-12-07T21:00:00Z"
            }"#,
        )
        .expect("Clock must deserialize cleanly");
        assert_eq!(null_clock.timestamp, "2026-12-07T02:41:50Z");
    }

    #[test]
    fn alpaca_broker_validation_rejects_complex_order_classes_with_extended_hours() {
        let broker = AlpacaBroker::new(
            "PKTEST1234567890".to_string(),
            "secret-test-value".to_string(),
            ExecutionEnv::Paper,
            true,
            false,
            false,
        )
        .unwrap();
        let snap = AccountSnapshot {
            equity_nav: FixedDecimal::from_i64(50_000).unwrap(),
            cash: FixedDecimal::from_i64(50_000).unwrap(),
            buying_power: FixedDecimal::from_i64(50_000).unwrap(),
            as_of_utc: "2026-12-08T22:00:00Z".to_string(),
            ..AccountSnapshot::default()
        };
        for cls in [
            crate::risk::OrderClass::Bracket,
            crate::risk::OrderClass::Oto,
            crate::risk::OrderClass::Oco,
        ] {
            let ord = OrderIntent {
                client_order_id: format!("ext-{}-1", cls.as_wire_str()),
                symbol: "AAPL".to_string(),
                asset_type: AssetType::Equity,
                side: OrderSide::Sell,
                order_type: OrderType::Limit,
                quantity: FixedDecimal::from_i64(5).unwrap(),
                limit_price: Some(FixedDecimal::from_i64(210).unwrap()),
                stop_price: None,
                option_type: None,
                strike: None,
                expiration: None,
                position_intent: Some(crate::risk::PositionIntentKind::SellToClose),
                extended_hours: true,
                time_in_force: Some("day".to_string()),
                order_class: Some(cls),
                take_profit_price: None,
                stop_loss_price: None,
                stop_loss_limit_price: None,
                invalidation_reason: None,
                reduce_only: false,
                rationale: "test".to_string(),
            };
            let err = broker.validate_order_for_broker(&ord, &snap).unwrap_err();
            assert!(
                err.contains("extended_hours=true"),
                "expected extended_hours rejection for {cls:?}, got {err}"
            );
        }
    }

    #[tokio::test]
    async fn submit_order_omits_blank_client_order_id_over_loopback() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = Vec::with_capacity(4096);
            let mut chunk = [0u8; 1024];
            let header_end = loop {
                let n = stream.read(&mut chunk).await.unwrap();
                assert!(n > 0, "eof before headers");
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let hdr_str = String::from_utf8_lossy(&buf[..header_end]);
            let content_len: usize = hdr_str
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            while buf.len() < header_end + content_len {
                let n = stream.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let body = String::from_utf8_lossy(
                &buf[header_end..(header_end + content_len).min(buf.len())],
            )
            .to_string();
            let resp_body = r#"{
                "id": "alp-blank-cid-1",
                "client_order_id": null,
                "symbol": "NVDA",
                "asset_class": "us_equity",
                "qty": "2",
                "filled_qty": "2",
                "filled_avg_price": "125.00",
                "side": "buy",
                "type": "limit",
                "limit_price": "125.00",
                "status": "filled",
                "filled_at": "2026-12-12T15:00:00Z"
            }"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
            body
        });

        let broker = AlpacaBroker::new_with_base_url(
            "PKTEST1234567890".to_string(),
            "secret-test-value".to_string(),
            format!("http://{addr}"),
            false,
        )
        .unwrap();
        let ord = OrderIntent {
            client_order_id: String::new(),
            symbol: "NVDA".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: FixedDecimal::from_i64(2).unwrap(),
            limit_price: Some(FixedDecimal::from_i64(125).unwrap()),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: None,
            extended_hours: false,
            time_in_force: Some("day".to_string()),
            order_class: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "blank cid regression".to_string(),
        };

        let submission = broker.submit_order(&ord, None).await.unwrap();
        let raw_body = server.await.unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw_body).unwrap();
        assert!(
            parsed.get("client_order_id").is_none(),
            "blank client_order_id must be omitted on the wire, got {parsed}"
        );
        match submission {
            OrderSubmission::Filled(fill) => {
                assert_eq!(fill.broker_order_ref, "alp-blank-cid-1");
                assert_eq!(fill.client_fill_id, "alpaca-alp-blank-cid-1");
            }
            other => panic!("expected Filled submission, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn list_open_orders_recovers_held_bracket_stops_per_parent_and_forwards_position_intent()
    {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let requests = Arc::new(Mutex::new(Vec::<String>::new()));
        let req_ref = Arc::clone(&requests);
        let submit_bodies = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let body_ref = Arc::clone(&submit_bodies);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let req_log = Arc::clone(&req_ref);
                let body_log = Arc::clone(&body_ref);
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(4096);
                    let mut chunk = [0u8; 1024];
                    let header_end = loop {
                        let n = stream.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let (first_line, content_len) = {
                        let hdr_str = String::from_utf8_lossy(&buf[..header_end]);
                        let first_line = hdr_str.lines().next().unwrap_or("").to_string();
                        let content_len: usize = hdr_str
                            .lines()
                            .find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                k.trim()
                                    .eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        (first_line, content_len)
                    };
                    req_log.lock().unwrap().push(first_line.clone());
                    while buf.len() < header_end + content_len {
                        let n = stream.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let resp_body = if first_line.starts_with("POST /v2/orders ") {
                        let body = String::from_utf8_lossy(
                            &buf[header_end..(header_end + content_len).min(buf.len())],
                        );
                        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&body) {
                            body_log.lock().unwrap().push(val);
                        }
                        r#"{"id":"ord-intent-1","client_order_id":"cid-pi-1","symbol":"AAPL","asset_class":"us_equity","qty":"5","filled_qty":"0","side":"buy","type":"limit","limit_price":"200","status":"new","position_intent":"buy_to_close"}"#.to_string()
                    } else if first_line.contains("status=open") {
                        assert!(
                            first_line.contains("nested=true"),
                            "list_open_orders must query nested=true, got {first_line}"
                        );
                        serde_json::json!([
                            {
                                "id": "tp-parent-a",
                                "symbol": "NVDA",
                                "side": "sell",
                                "type": "limit",
                                "qty": "10",
                                "filled_qty": "0",
                                "limit_price": "150.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "entry-a"
                            },
                            {
                                "id": "sl-parent-a",
                                "symbol": "NVDA",
                                "side": "sell",
                                "type": "stop",
                                "qty": "10",
                                "filled_qty": "0",
                                "stop_price": "120.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "entry-a"
                            },
                            {
                                "id": "tp-parent-b",
                                "symbol": "NVDA",
                                "side": "sell",
                                "type": "limit",
                                "qty": "5",
                                "filled_qty": "0",
                                "limit_price": "155.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "entry-b"
                            },
                            {
                                "id": "oto-leg-1",
                                "symbol": "TSLA",
                                "side": "sell",
                                "type": "limit",
                                "qty": "4",
                                "filled_qty": "0",
                                "limit_price": "300.00",
                                "status": "new",
                                "order_class": "oto",
                                "parent_order_id": "entry-oto"
                            }
                        ])
                        .to_string()
                    } else if first_line.contains("status=closed") {
                        assert!(first_line.contains("nested=true"));
                        assert!(first_line.contains("limit=500"));
                        assert!(first_line.contains("direction=desc"));
                        serde_json::json!([
                            {
                                "id": "entry-oto",
                                "symbol": "TSLA",
                                "side": "buy",
                                "type": "limit",
                                "qty": "corrupt_non_bracket_should_be_ignored",
                                "status": "filled",
                                "order_class": "oto"
                            },
                            {
                                "id": "entry-b",
                                "symbol": "NVDA",
                                "side": "buy",
                                "type": "limit",
                                "qty": "5",
                                "filled_qty": "5",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [
                                    {
                                        "id": "tp-parent-b",
                                        "symbol": "NVDA",
                                        "side": "sell",
                                        "type": "limit",
                                        "qty": "5",
                                        "filled_qty": "0",
                                        "limit_price": "155.00",
                                        "status": "new",
                                        "order_class": "bracket"
                                    },
                                    {
                                        "id": "sl-parent-b-held",
                                        "symbol": "NVDA",
                                        "side": "sell",
                                        "type": "stop",
                                        "qty": "5",
                                        "filled_qty": "0",
                                        "stop_price": "118.00",
                                        "status": "held",
                                        "order_class": "bracket"
                                    }
                                ]
                            }
                        ])
                        .to_string()
                    } else {
                        "[]".to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let broker = AlpacaBroker::new_with_base_url(
            "PKTEST1234567890".to_string(),
            "secret-test-value".to_string(),
            format!("http://{addr}"),
            false,
        )
        .unwrap();

        let open = broker.list_open_orders().await.unwrap();
        let recovered_sl = open
            .iter()
            .find(|o| o.broker_order_ref == "sl-parent-b-held")
            .expect("held stop-loss leg for second NVDA bracket must be recovered");
        assert_eq!(recovered_sl.status, "held");
        assert_eq!(recovered_sl.parent_order_id.as_deref(), Some("entry-b"));
        assert_eq!(
            recovered_sl.stop_price,
            Some(FixedDecimal::from_str_exact("118").unwrap())
        );

        let ord = OrderIntent {
            client_order_id: "cid-pi-1".to_string(),
            symbol: "AAPL".to_string(),
            asset_type: AssetType::Equity,
            side: OrderSide::Buy,
            order_type: OrderType::Limit,
            quantity: FixedDecimal::from_i64(5).unwrap(),
            limit_price: Some(FixedDecimal::from_i64(200).unwrap()),
            stop_price: None,
            option_type: None,
            strike: None,
            expiration: None,
            position_intent: Some(crate::risk::PositionIntentKind::BuyToClose),
            extended_hours: false,
            time_in_force: Some("day".to_string()),
            order_class: None,
            take_profit_price: None,
            stop_loss_price: None,
            stop_loss_limit_price: None,
            invalidation_reason: None,
            reduce_only: false,
            rationale: "short cover position intent".to_string(),
        };
        let _ = broker.submit_order(&ord, None).await.unwrap();
        let bodies = submit_bodies.lock().unwrap();
        assert_eq!(
            bodies[0].get("position_intent").and_then(|v| v.as_str()),
            Some("buy_to_close")
        );
    }

    #[tokio::test]
    async fn bracket_recovery_retries_crowded_page_and_fails_closed_on_corrupt_decimal() {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let closed_queries = Arc::new(Mutex::new(Vec::<String>::new()));
        let q_ref = Arc::clone(&closed_queries);
        let corrupt_mode = Arc::new(Mutex::new(false));
        let corrupt_ref = Arc::clone(&corrupt_mode);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let q_log = Arc::clone(&q_ref);
                let is_corrupt = Arc::clone(&corrupt_ref);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let hdr = String::from_utf8_lossy(&buf[..n]);
                    let first = hdr.lines().next().unwrap_or("");
                    let body = if first.contains("status=open") {
                        serde_json::json!([
                            {
                                "id": "tp-msft",
                                "symbol": "MSFT",
                                "side": "sell",
                                "type": "limit",
                                "qty": "3",
                                "filled_qty": "0",
                                "limit_price": "450.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "ent-msft"
                            },
                            {
                                "id": "tp-aapl",
                                "symbol": "AAPL",
                                "side": "sell",
                                "type": "limit",
                                "qty": "2",
                                "filled_qty": "0",
                                "limit_price": "240.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "ent-aapl"
                            }
                        ])
                        .to_string()
                    } else {
                        q_log.lock().unwrap().push(first.to_string());
                        if *is_corrupt.lock().unwrap() {
                            serde_json::json!([{
                                "id": "ent-aapl",
                                "symbol": "AAPL",
                                "side": "buy",
                                "type": "limit",
                                "qty": "2",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [{
                                    "id": "sl-aapl-bad",
                                    "symbol": "AAPL",
                                    "side": "sell",
                                    "type": "stop",
                                    "qty": "bad_decimal",
                                    "status": "held",
                                    "order_class": "bracket"
                                }]
                            }])
                            .to_string()
                        } else if first.contains("symbols=AAPL%2CMSFT")
                            || first.contains("symbols=AAPL,MSFT")
                        {
                            // Multi-symbol page hits 500-order cap with only AAPL's parent present.
                            let mut page = Vec::with_capacity(500);
                            page.push(serde_json::json!({
                                "id": "ent-aapl",
                                "symbol": "AAPL",
                                "side": "buy",
                                "type": "limit",
                                "qty": "2",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [{
                                    "id": "sl-aapl-held",
                                    "symbol": "AAPL",
                                    "side": "sell",
                                    "type": "stop",
                                    "qty": "2",
                                    "stop_price": "210.00",
                                    "status": "held",
                                    "order_class": "bracket"
                                }]
                            }));
                            for i in 1..500 {
                                page.push(serde_json::json!({
                                    "id": format!("churn-{i}"),
                                    "symbol": "AAPL",
                                    "side": "buy",
                                    "type": "limit",
                                    "qty": "1",
                                    "status": "canceled",
                                    "order_class": "simple"
                                }));
                            }
                            serde_json::Value::Array(page).to_string()
                        } else {
                            serde_json::json!([{
                                "id": "ent-msft",
                                "symbol": "MSFT",
                                "side": "buy",
                                "type": "limit",
                                "qty": "3",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [{
                                    "id": "sl-msft-held",
                                    "symbol": "MSFT",
                                    "side": "sell",
                                    "type": "stop",
                                    "qty": "3",
                                    "stop_price": "400.00",
                                    "status": "held",
                                    "order_class": "bracket"
                                }]
                            }])
                            .to_string()
                        }
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let broker = AlpacaBroker::new_with_base_url(
            "PKTEST1234567890".to_string(),
            "secret-test-value".to_string(),
            format!("http://{addr}"),
            false,
        )
        .unwrap();

        let open = broker.list_open_orders().await.unwrap();
        assert!(open.iter().any(|o| o.broker_order_ref == "sl-aapl-held"));
        assert!(open.iter().any(|o| o.broker_order_ref == "sl-msft-held"));
        assert!(closed_queries
            .lock()
            .unwrap()
            .iter()
            .any(|q| q.contains("symbols=MSFT") && !q.contains("AAPL")));

        *corrupt_mode.lock().unwrap() = true;
        let err = broker.list_open_orders().await.unwrap_err();
        assert!(
            matches!(err, BrokerError::OrderRejected(_)),
            "expected fail-closed decimal error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn bracket_recovery_matches_unlinked_legs_and_duplicate_limit_legs_without_stop() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let hdr = String::from_utf8_lossy(&buf[..n]);
                    let first = hdr.lines().next().unwrap_or("");
                    let body = if first.contains("status=open") {
                        serde_json::json!([
                            // Unlinked detached TP (`parent_order_id: null`)
                            {
                                "id": "tp-unlinked-1",
                                "symbol": "U",
                                "side": "sell",
                                "type": "limit",
                                "qty": "10",
                                "filled_qty": "0",
                                "limit_price": "32.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": null
                            },
                            // Two non-terminal Limit legs (`new` + `pending_replace`) with 0 stop legs
                            {
                                "id": "tp-rep-1",
                                "symbol": "AMD",
                                "side": "sell",
                                "type": "limit",
                                "qty": "4",
                                "filled_qty": "0",
                                "limit_price": "180.00",
                                "status": "new",
                                "order_class": "bracket",
                                "parent_order_id": "ent-amd"
                            },
                            {
                                "id": "tp-rep-2",
                                "symbol": "AMD",
                                "side": "sell",
                                "type": "limit",
                                "qty": "4",
                                "filled_qty": "0",
                                "limit_price": "182.00",
                                "status": "pending_replace",
                                "order_class": "bracket",
                                "parent_order_id": "ent-amd"
                            }
                        ])
                        .to_string()
                    } else {
                        serde_json::json!([
                            {
                                "id": "ent-u-unlinked",
                                "symbol": "U",
                                "side": "buy",
                                "type": "limit",
                                "qty": "10",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [
                                    {
                                        "id": "tp-unlinked-1",
                                        "symbol": "U",
                                        "side": "sell",
                                        "type": "limit",
                                        "qty": "10",
                                        "status": "new",
                                        "order_class": "bracket"
                                    },
                                    {
                                        "id": "sl-u-held",
                                        "symbol": "U",
                                        "side": "sell",
                                        "type": "stop",
                                        "qty": "10",
                                        "stop_price": "24.00",
                                        "status": "held",
                                        "order_class": "bracket"
                                    }
                                ]
                            },
                            {
                                "id": "ent-amd",
                                "symbol": "AMD",
                                "side": "buy",
                                "type": "limit",
                                "qty": "4",
                                "status": "filled",
                                "order_class": "bracket",
                                "legs": [
                                    {
                                        "id": "sl-amd-held",
                                        "symbol": "AMD",
                                        "side": "sell",
                                        "type": "stop",
                                        "qty": "4",
                                        "stop_price": "140.00",
                                        "status": "held",
                                        "order_class": "bracket"
                                    }
                                ]
                            }
                        ])
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let broker = AlpacaBroker::new_with_base_url(
            "PKTEST1234567890".to_string(),
            "secret-test-value".to_string(),
            format!("http://{addr}"),
            false,
        )
        .unwrap();

        let open = broker.list_open_orders().await.unwrap();
        let u_tp = open
            .iter()
            .find(|o| o.broker_order_ref == "tp-unlinked-1")
            .unwrap();
        assert_eq!(
            u_tp.parent_order_id.as_deref(),
            Some("ent-u-unlinked"),
            "unlinked open TP must receive backfilled parent_order_id"
        );
        let u_sl = open
            .iter()
            .find(|o| o.broker_order_ref == "sl-u-held")
            .expect("unlinked bracket held SL must be recovered");
        assert_eq!(u_sl.parent_order_id.as_deref(), Some("ent-u-unlinked"));
        assert!(
            open.iter().any(|o| o.broker_order_ref == "sl-amd-held"),
            "two Limit legs without a Stop must still recover hidden held SL"
        );
    }
}
