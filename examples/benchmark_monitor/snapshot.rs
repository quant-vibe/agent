//! Read-only public feed fetching, immutable atomic snapshot capture, and verified offline loading.
use super::{sha, store};
use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, TimeZone, Utc};
use quant_agent::config::{DEFAULT_API_BASE_URL, DEFAULT_BENCHMARK_SYMBOL};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{ErrorKind, Read},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration as StdDuration,
};
use url::{Host, Url};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};

pub const MAX_RESPONSE: usize = 32 * 1024 * 1024;
pub const MAX_HISTORY_DAYS: u32 = 1095;
pub const MIN_HISTORY_DAYS: u32 = 7;
const RUNS_LIMIT: usize = 50;
const FILLS_LIMIT: usize = 500;
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

pub const SNAPSHOT_CAPTURE_FILE: &str = "capture.json";
pub const SNAPSHOT_MANIFEST_FILE: &str = "inputs.sha256";
pub const SNAPSHOT_SPY_FILE: &str = "spy.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureMetadata {
    pub schema_version: u32,
    pub captured_at_utc: DateTime<Utc>,
    pub history_days: u32,
    pub benchmark_symbol: String,
    pub desks: [String; 2],
    pub source_origin: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedOrigin {
    pub origin: String,
    pub host: String,
    pub port: u16,
    pub https_only: bool,
    pub is_loopback: bool,
    pub is_default: bool,
}

pub struct RawBundle {
    pub desks: [Vec<u8>; 2],
    pub spy: Vec<u8>,
    pub now: DateTime<Utc>,
    pub captured_history_days: u32,
    pub effective_history_days: u32,
    pub source_mode: &'static str,
    pub source_origin: String,
    pub is_default_origin: bool,
    pub manifest_sha256: Option<String>,
}

pub fn desk_snapshot_filename(desk: &str) -> String {
    format!("ag_{desk}.json")
}

pub fn validate_history_days(days: u32) -> Result<u32> {
    ensure!(
        days == 0 || (MIN_HISTORY_DAYS..=MAX_HISTORY_DAYS).contains(&days),
        "history days must be 0 (all available up to {MAX_HISTORY_DAYS}) or between {MIN_HISTORY_DAYS} and {MAX_HISTORY_DAYS}"
    );
    Ok(days)
}

pub fn spy_bars_for_days(days: u32) -> usize {
    if days == 0 {
        1000
    } else {
        ((days as usize).saturating_mul(4) / 5).clamp(60, 1000)
    }
}

fn is_disallowed_remote_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    let is_this_network = octets[0] == 0;
    let is_cgnat = octets[0] == 100 && (64..=127).contains(&octets[1]);
    let is_ietf_protocol = octets[0] == 192 && octets[1] == 0 && octets[2] == 0;
    let is_benchmark = octets[0] == 198 && matches!(octets[1], 18 | 19);
    let is_doc = (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113);
    let is_reserved = octets[0] >= 240;
    ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || is_this_network
        || is_cgnat
        || is_ietf_protocol
        || is_benchmark
        || is_doc
        || is_reserved
}

fn is_disallowed_remote_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_disallowed_remote_ipv4(mapped);
    }
    let segs = ip.segments();
    let is_global_unicast = (segs[0] & 0xe000) == 0x2000;
    // RFC 6890 / RFC 2928 IETF Protocol Assignments (2001::/23: 2001:0000:: - 2001:01ff:ffff:...)
    let is_ietf_protocol = segs[0] == 0x2001 && (segs[1] & 0xfe00) == 0x0000;
    let is_doc = segs[0] == 0x2001 && segs[1] == 0x0db8;
    let is_6to4 = segs[0] == 0x2002;
    !is_global_unicast
        || is_ietf_protocol
        || is_doc
        || is_6to4
        || ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
}

pub fn is_disallowed_remote_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_remote_ipv4(v4),
        IpAddr::V6(v6) => is_disallowed_remote_ipv6(v6),
    }
}

/// Validates and normalizes an origin-only API base URL.
/// Remote hosts require HTTPS and public IPs; plain HTTP is restricted strictly to literal loopback IPs.
pub fn validate_api_base_url(raw: Option<&str>) -> Result<ValidatedOrigin> {
    let candidate = match raw {
        Some(explicit) => {
            ensure!(
                !explicit.bytes().any(|b| b.is_ascii_control()),
                "API base URL must not contain control characters"
            );
            let trimmed = explicit.trim();
            ensure!(!trimmed.is_empty(), "API base URL must not be empty");
            trimmed
        }
        None => DEFAULT_API_BASE_URL,
    };
    let parsed = Url::parse(candidate).context("invalid API base URL")?;
    ensure!(
        parsed.username().is_empty() && parsed.password().is_none(),
        "API base URL must not contain embedded credentials"
    );
    ensure!(
        parsed.query().is_none() && parsed.fragment().is_none(),
        "API base URL must not contain query parameters or fragments"
    );
    ensure!(
        matches!(parsed.path(), "" | "/"),
        "API base URL must be an origin without a path prefix"
    );
    ensure!(parsed.port() != Some(0), "API base URL must not use port 0");
    let host = parsed.host().context("API base URL missing host")?;
    let port = parsed
        .port_or_known_default()
        .context("API base URL missing port")?;

    let (https_only, is_loopback, host_str) = match parsed.scheme() {
        "https" => match host {
            Host::Domain(domain) => {
                ensure!(
                    !domain.is_empty() && !domain.ends_with('.'),
                    "API base URL host must not be empty or end with a trailing dot"
                );
                ensure!(
                    !domain.eq_ignore_ascii_case("localhost")
                        && !domain.to_ascii_lowercase().ends_with(".localhost"),
                    "HTTPS API base URL must not target localhost"
                );
                (true, false, domain.to_owned())
            }
            Host::Ipv4(ip) => {
                ensure!(
                    !is_disallowed_remote_ipv4(ip),
                    "HTTPS API base URL must not target private, loopback, or link-local IP"
                );
                (true, false, ip.to_string())
            }
            Host::Ipv6(ip) => {
                ensure!(
                    !is_disallowed_remote_ipv6(ip),
                    "HTTPS API base URL must not target private, loopback, or link-local IP"
                );
                (true, false, ip.to_string())
            }
        },
        "http" => match host {
            Host::Ipv4(ip) if ip.is_loopback() => (false, true, ip.to_string()),
            Host::Ipv6(ip) if ip.is_loopback() => (false, true, ip.to_string()),
            _ => {
                bail!("plain HTTP API base URL is permitted only for literal loopback IP addresses")
            }
        },
        other => bail!("unsupported API base URL scheme: {other}"),
    };

    let origin = parsed.origin().ascii_serialization();
    let default_origin = Url::parse(DEFAULT_API_BASE_URL)
        .context("invalid DEFAULT_API_BASE_URL")?
        .origin()
        .ascii_serialization();
    let is_default = origin == default_origin;

    Ok(ValidatedOrigin {
        origin,
        host: host_str,
        port,
        https_only,
        is_loopback,
        is_default,
    })
}

async fn resolve_public_addrs(origin: &ValidatedOrigin) -> Result<Option<Vec<SocketAddr>>> {
    if origin.is_loopback || origin.host.parse::<IpAddr>().is_ok() {
        return Ok(None);
    }
    let resolved: Vec<SocketAddr> = tokio::time::timeout(
        StdDuration::from_secs(10),
        tokio::net::lookup_host((origin.host.as_str(), origin.port)),
    )
    .await
    .context("DNS resolution timed out for API base URL")?
    .context("DNS resolution failed for API base URL")?
    .collect();
    ensure!(
        !resolved.is_empty(),
        "DNS resolution returned no addresses for API base URL"
    );
    for addr in &resolved {
        ensure!(
            !is_disallowed_remote_ip(addr.ip()),
            "API base URL resolved to disallowed non-public IP address"
        );
    }
    Ok(Some(resolved))
}

async fn get(client: &reqwest::Client, base_url: &str, path: &str) -> Result<Vec<u8>> {
    let path_no_query = path.split('?').next().unwrap_or(path);
    let mut response = client
        .get(format!("{base_url}{path}"))
        .send()
        .await
        .map_err(|e| {
            anyhow::anyhow!(
                "public feed request failed for {path_no_query}: {}",
                e.without_url()
            )
        })?;
    ensure!(
        response.status() == reqwest::StatusCode::OK,
        "public feed status {} for {path_no_query}",
        response.status()
    );
    if let Some(len) = response.content_length() {
        ensure!(len <= MAX_RESPONSE as u64, "oversize public export");
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|e| {
        anyhow::anyhow!(
            "public feed read failed for {path_no_query}: {}",
            e.without_url()
        )
    })? {
        let next_len = data
            .len()
            .checked_add(chunk.len())
            .context("public export length overflow")?;
        ensure!(next_len <= MAX_RESPONSE, "oversize public export");
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

pub async fn fetch_live(
    desks: &[&str; 2],
    history_days: u32,
    api_base_url: Option<&str>,
) -> Result<RawBundle> {
    let history_days = validate_history_days(history_days)?;
    let validated = validate_api_base_url(api_base_url)?;
    let mut builder = reqwest::Client::builder()
        .https_only(validated.https_only)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(StdDuration::from_secs(10))
        .timeout(StdDuration::from_secs(30));
    if let Some(addrs) = resolve_public_addrs(&validated).await? {
        builder = builder.resolve_to_addrs(&validated.host, &addrs);
    }
    let client = builder.build()?;
    let paper = |desk: &str| {
        format!(
            "/api/v1/platform/arena/agents/ag_{desk}?runs_limit={RUNS_LIMIT}&fills_limit={FILLS_LIMIT}"
        )
    };
    let a = get(&client, &validated.origin, &paper(desks[0])).await?;
    let b = get(&client, &validated.origin, &paper(desks[1])).await?;
    let bars = spy_bars_for_days(history_days);
    let spy = get(
        &client,
        &validated.origin,
        &format!("/api/v1/ohlcv/{DEFAULT_BENCHMARK_SYMBOL}?bars={bars}"),
    )
    .await?;
    Ok(RawBundle {
        desks: [a, b],
        spy,
        now: Utc::now(),
        captured_history_days: history_days,
        effective_history_days: history_days,
        source_mode: "live",
        source_origin: validated.origin,
        is_default_origin: validated.is_default,
        manifest_sha256: None,
    })
}

pub(crate) fn strip_trailing_slashes(path: &Path) -> PathBuf {
    let s = path.to_string_lossy();
    let trimmed = s.trim_end_matches('/');
    if trimmed.is_empty() {
        path.to_path_buf()
    } else {
        PathBuf::from(trimmed)
    }
}

/// Normalizes trailing `/` and `/.` segments before `symlink_metadata()` so POSIX `lstat`
/// cannot dereference a symlinked directory via `symlink/` or `symlink/.` while keeping `.` valid.
pub(crate) fn normalize_dir_for_lstat(path: &Path) -> PathBuf {
    let mut cur = strip_trailing_slashes(path);
    while cur != Path::new(".") && cur != Path::new("/") {
        let s = cur.to_string_lossy();
        if let Some(prefix) = s.strip_suffix("/.") {
            let next = if prefix.is_empty() { "/" } else { prefix };
            cur = strip_trailing_slashes(Path::new(next));
        } else {
            break;
        }
    }
    cur
}

pub(crate) fn parent_dir(path: &Path) -> Result<&Path> {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => Ok(p),
        Some(_) => Ok(Path::new(".")),
        None => bail!("missing parent directory for {}", path.display()),
    }
}

pub(crate) fn ensure_real_dir(path: &Path, label: &str) -> Result<PathBuf> {
    let normalized = normalize_dir_for_lstat(path);
    let meta = normalized
        .symlink_metadata()
        .with_context(|| format!("{label} does not exist: {}", normalized.display()))?;
    ensure!(
        !meta.file_type().is_symlink() && meta.is_dir(),
        "{label} is not a real directory (or is a symlink): {}",
        normalized.display()
    );
    Ok(normalized)
}

fn open_regular_nofollow(path: &Path) -> std::io::Result<File> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Linux / macOS O_NOFOLLOW flags without adding a `libc` crate dependency.
        #[cfg(all(
            target_os = "linux",
            any(
                target_arch = "aarch64",
                target_arch = "arm",
                target_arch = "powerpc",
                target_arch = "powerpc64",
                target_arch = "m68k"
            )
        ))]
        opts.custom_flags(0x8000);
        #[cfg(all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "x86",
                target_arch = "riscv64",
                target_arch = "riscv32",
                target_arch = "s390x",
                target_arch = "loongarch64",
                target_arch = "mips",
                target_arch = "mips64",
                target_arch = "sparc",
                target_arch = "sparc64"
            )
        ))]
        opts.custom_flags(0x20000);
        #[cfg(target_os = "macos")]
        opts.custom_flags(0x0100);
    }
    opts.open(path)
}

pub fn check_snapshot_destination_available(raw_dir: &Path) -> Result<()> {
    let dir = normalize_dir_for_lstat(raw_dir);
    ensure!(
        dir.file_name().is_some(),
        "snapshot destination must name a directory"
    );
    match dir.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Ok(_) => bail!(
            "refusing to write snapshot into existing path: {}",
            dir.display()
        ),
        Err(e) => return Err(e).with_context(|| format!("stat failed for {}", dir.display())),
    }
    if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        let norm_parent = normalize_dir_for_lstat(parent);
        if let Ok(meta) = norm_parent.symlink_metadata() {
            ensure!(
                !meta.file_type().is_symlink() && meta.is_dir(),
                "snapshot parent path is not a real directory: {}",
                norm_parent.display()
            );
        }
    }
    Ok(())
}

/// Atomically persists a new immutable mode-0700 snapshot directory plus a canonical LF-terminated
/// sorted `inputs.sha256` manifest. Refuses existing destinations and symlinks.
pub fn save_snapshot(raw_dir: &Path, desks: &[&str; 2], bundle: &RawBundle) -> Result<String> {
    let dir = normalize_dir_for_lstat(raw_dir);
    check_snapshot_destination_available(&dir)?;
    let parent = parent_dir(&dir)?;
    let norm_parent = normalize_dir_for_lstat(parent);
    if norm_parent.symlink_metadata().is_err() {
        fs::create_dir_all(&norm_parent).with_context(|| {
            format!("failed to create snapshot parent {}", norm_parent.display())
        })?;
    }
    let parent = ensure_real_dir(&norm_parent, "snapshot parent")?;

    let meta = CaptureMetadata {
        schema_version: 1,
        captured_at_utc: bundle.now,
        history_days: bundle.captured_history_days,
        benchmark_symbol: DEFAULT_BENCHMARK_SYMBOL.to_owned(),
        desks: [desks[0].to_owned(), desks[1].to_owned()],
        source_origin: bundle.source_origin.clone(),
    };
    let capture_bytes = serde_json::to_vec_pretty(&meta)?;
    let mut entries: BTreeMap<String, &[u8]> = BTreeMap::new();
    entries.insert(desk_snapshot_filename(desks[0]), &bundle.desks[0]);
    entries.insert(desk_snapshot_filename(desks[1]), &bundle.desks[1]);
    entries.insert(SNAPSHOT_SPY_FILE.to_owned(), &bundle.spy);
    entries.insert(SNAPSHOT_CAPTURE_FILE.to_owned(), &capture_bytes);

    let mut manifest = String::new();
    for (name, bytes) in &entries {
        manifest.push_str(&format!("{}  {name}\n", sha(bytes)));
    }

    let staging = tempfile::Builder::new()
        .prefix(".snapshot-stage-")
        .tempdir_in(&parent)?;
    #[cfg(unix)]
    fs::set_permissions(staging.path(), fs::Permissions::from_mode(0o700))?;

    for (name, bytes) in &entries {
        store(&staging.path().join(name), bytes, false)?;
    }
    store(
        &staging.path().join(SNAPSHOT_MANIFEST_FILE),
        manifest.as_bytes(),
        false,
    )?;
    File::open(staging.path())?.sync_all()?;

    // Re-check non-existence right before atomic rename.
    match dir.symlink_metadata() {
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Ok(_) => bail!(
            "refusing to overwrite existing snapshot destination: {}",
            dir.display()
        ),
        Err(e) => return Err(e.into()),
    }
    fs::rename(staging.path(), &dir)
        .with_context(|| format!("failed to commit staged snapshot to {}", dir.display()))?;
    let _ = staging.keep();
    File::open(&parent)?.sync_all()?;
    Ok(sha(manifest.as_bytes()))
}

/// Canonical bounded regular-file reader using `lstat` + Unix `O_NOFOLLOW` + `(dev, ino)`
/// verification + bounded `take(max_bytes + 1)`.
pub(crate) fn read_regular_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let lstat = path
        .symlink_metadata()
        .with_context(|| format!("missing file: {}", path.display()))?;
    ensure!(
        !lstat.file_type().is_symlink() && lstat.is_file() && lstat.len() <= max_bytes,
        "refusing symlink, non-regular, or oversize file: {}",
        path.display()
    );
    let file = open_regular_nofollow(path)
        .with_context(|| format!("failed to open regular file: {}", path.display()))?;
    let fstat = file.metadata()?;
    ensure!(
        fstat.is_file() && fstat.len() <= max_bytes,
        "refusing non-regular or oversize file: {}",
        path.display()
    );
    #[cfg(unix)]
    ensure!(
        lstat.dev() == fstat.dev() && lstat.ino() == fstat.ino(),
        "file changed while opening: {}",
        path.display()
    );

    let mut data = Vec::with_capacity((fstat.len() as usize).min(max_bytes as usize));
    let mut reader = file.take(max_bytes.saturating_add(1));
    reader.read_to_end(&mut data)?;
    ensure!(
        (data.len() as u64) <= max_bytes,
        "oversize file: {}",
        path.display()
    );
    Ok(data)
}

/// Loads and SHA-256 verifies a frozen snapshot directory with zero network access.
pub fn load_snapshot(
    raw_dir: &Path,
    desks: &[&str; 2],
    days_override: Option<u32>,
) -> Result<RawBundle> {
    let dir = ensure_real_dir(raw_dir, "snapshot path")?;

    let expected_files: BTreeSet<String> = [
        desk_snapshot_filename(desks[0]),
        desk_snapshot_filename(desks[1]),
        SNAPSHOT_SPY_FILE.to_owned(),
        SNAPSHOT_CAPTURE_FILE.to_owned(),
    ]
    .into_iter()
    .collect();

    // Ensure the snapshot directory contains ONLY the exact expected regular files + manifest.
    let mut allowed_dir_entries = expected_files.clone();
    allowed_dir_entries.insert(SNAPSHOT_MANIFEST_FILE.to_owned());
    let mut actual_dir_entries = BTreeSet::new();
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        ensure!(
            !file_type.is_symlink() && file_type.is_file(),
            "unexpected non-regular entry in snapshot directory"
        );
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF-8 entry in snapshot directory"))?;
        ensure!(
            allowed_dir_entries.contains(&name),
            "unexpected untracked file in snapshot directory: {name}"
        );
        actual_dir_entries.insert(name);
    }
    ensure!(
        actual_dir_entries == allowed_dir_entries,
        "snapshot directory is missing required files"
    );

    let manifest_bytes = read_regular_file(&dir.join(SNAPSHOT_MANIFEST_FILE), MAX_MANIFEST_BYTES)?;
    let manifest_text = String::from_utf8(manifest_bytes.clone())
        .context("snapshot manifest is not valid UTF-8")?;
    ensure!(
        !manifest_text.is_empty() && !manifest_text.contains('\r') && manifest_text.ends_with('\n'),
        "snapshot manifest must be non-empty LF-terminated UTF-8"
    );

    let mut verified_files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut prev_name: Option<String> = None;
    let body = manifest_text.strip_suffix('\n').unwrap();
    for line in body.split('\n') {
        let (hash, name) = line
            .split_once("  ")
            .context("invalid snapshot manifest line format")?;
        ensure!(
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "invalid checksum in snapshot manifest"
        );
        ensure!(
            !name.is_empty()
                && !name.contains('/')
                && !name.contains('\\')
                && name != "."
                && name != ".."
                && name != SNAPSHOT_MANIFEST_FILE,
            "invalid filename in snapshot manifest"
        );
        if let Some(prev) = &prev_name {
            ensure!(
                prev.as_str() < name,
                "snapshot manifest is not strictly sorted"
            );
        }
        prev_name = Some(name.to_owned());
        ensure!(
            expected_files.contains(name),
            "unexpected file listed in snapshot manifest: {name}"
        );
        let bytes = read_regular_file(&dir.join(name), MAX_RESPONSE as u64)?;
        ensure!(sha(&bytes) == hash, "snapshot checksum mismatch for {name}");
        ensure!(
            verified_files.insert(name.to_owned(), bytes).is_none(),
            "duplicate file in snapshot manifest: {name}"
        );
    }
    ensure!(
        verified_files.len() == expected_files.len(),
        "snapshot manifest is missing required files"
    );

    let mut canonical = String::new();
    for (name, bytes) in &verified_files {
        canonical.push_str(&format!("{}  {name}\n", sha(bytes)));
    }
    ensure!(
        manifest_bytes == canonical.as_bytes(),
        "snapshot manifest is not canonical"
    );

    let capture: CaptureMetadata = serde_json::from_slice(
        verified_files
            .get(SNAPSHOT_CAPTURE_FILE)
            .context("missing capture metadata")?,
    )
    .context("invalid capture.json")?;
    ensure!(
        capture.schema_version == 1
            && capture.benchmark_symbol == DEFAULT_BENCHMARK_SYMBOL
            && capture.desks == [desks[0], desks[1]],
        "snapshot capture metadata mismatch"
    );
    let min_plausible = Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).single().unwrap();
    ensure!(
        capture.captured_at_utc >= min_plausible && capture.captured_at_utc <= Utc::now(),
        "snapshot captured_at_utc is out of bounds or in the future"
    );
    let captured_history_days = validate_history_days(capture.history_days)?;
    let validated_origin = validate_api_base_url(Some(&capture.source_origin))
        .context("invalid source_origin in capture.json")?;
    ensure!(
        capture.source_origin == validated_origin.origin,
        "non-canonical source_origin in capture.json"
    );

    let effective_history_days = match days_override {
        Some(ov) => {
            let ov = validate_history_days(ov)?;
            if captured_history_days > 0 && (ov == 0 || ov > captured_history_days) {
                bail!(
                    "cannot widen offline snapshot (--days {ov}) beyond captured history_days ({captured_history_days})"
                );
            }
            ov
        }
        None => captured_history_days,
    };

    let desk_a = verified_files
        .remove(&desk_snapshot_filename(desks[0]))
        .context("missing short-term snapshot")?;
    let desk_b = verified_files
        .remove(&desk_snapshot_filename(desks[1]))
        .context("missing long-term snapshot")?;
    let spy = verified_files
        .remove(SNAPSHOT_SPY_FILE)
        .context("missing SPY snapshot")?;

    Ok(RawBundle {
        desks: [desk_a, desk_b],
        spy,
        now: capture.captured_at_utc,
        captured_history_days,
        effective_history_days,
        source_mode: "offline_snapshot",
        source_origin: validated_origin.origin,
        is_default_origin: validated_origin.is_default,
        manifest_sha256: Some(sha(&manifest_bytes)),
    })
}
