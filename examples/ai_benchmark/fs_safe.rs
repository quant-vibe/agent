//! Symlink-safe regular-file I/O, atomic private directory creation, fd-based noclobber writes,
//! exact-closure SHA-256 manifest verification, and canonical digest helpers.

use anyhow::{bail, ensure, Context, Result};
use quant_agent::templates::encode_canonical_json_ascii;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};

pub const MAX_DATASET_FILE_BYTES: u64 = 32 * 1024 * 1024;
pub const MAX_MANIFEST_BYTES: u64 = 2 * 1024 * 1024;

pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes.as_ref()))
}

pub fn canonical_json_bytes(value: &Value) -> Vec<u8> {
    let mut out = String::new();
    encode_canonical_json_ascii(value, &mut out);
    out.into_bytes()
}

pub fn canonical_json_sha256(value: &Value) -> String {
    sha256_hex(canonical_json_bytes(value))
}

pub fn is_lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub fn is_non_zero_lower_hex(s: &str, len: usize) -> bool {
    is_lower_hex(s, len) && s.bytes().any(|b| b != b'0')
}

pub fn is_clean_opaque_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !matches!(s, "." | "..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Normalizes trailing `/` and `/.` path suffixes by raw string inspection so `symlink_metadata()`
/// inspects the target leaf itself (never dereferencing a symlink via `link/` or `link/.`).
pub fn normalize_dir_for_lstat(path: &Path) -> PathBuf {
    let mut raw = path.to_string_lossy().into_owned();
    loop {
        let stripped = raw.trim_end_matches('/');
        if stripped.is_empty() {
            return if raw.starts_with('/') {
                PathBuf::from("/")
            } else {
                PathBuf::new()
            };
        }
        if let Some(prefix) = stripped.strip_suffix("/.") {
            raw = if prefix.is_empty() {
                "/".to_owned()
            } else {
                prefix.to_owned()
            };
            continue;
        }
        return PathBuf::from(stripped);
    }
}

/// Ensures `dir` exists as a real directory and that no traversed path component is a symlink.
pub fn ensure_real_dir(dir: &Path) -> Result<()> {
    let raw = dir.to_string_lossy();
    ensure!(
        !raw.is_empty() && !raw.bytes().any(|b| b.is_ascii_control()),
        "directory path must be non-empty without control characters"
    );
    let normalized = normalize_dir_for_lstat(dir);
    let mut probe = PathBuf::new();
    for comp in normalized.components() {
        match comp {
            Component::Prefix(p) => probe.push(p.as_os_str()),
            Component::RootDir => probe.push(Path::new("/")),
            Component::CurDir => {
                if probe.as_os_str().is_empty() {
                    probe.push(".");
                }
            }
            Component::ParentDir => probe.push(".."),
            Component::Normal(part) => probe.push(part),
        }
        let meta = fs::symlink_metadata(&probe)
            .with_context(|| format!("directory component missing: {}", probe.display()))?;
        ensure!(
            !meta.file_type().is_symlink(),
            "refusing symlink in directory path: {}",
            probe.display()
        );
        ensure!(
            meta.is_dir(),
            "expected directory component, found non-directory: {}",
            probe.display()
        );
    }
    Ok(())
}

#[cfg(unix)]
fn unix_o_nofollow_flag() -> Option<i32> {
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
    {
        Some(0x8000)
    }
    #[cfg(all(
        target_os = "linux",
        not(any(
            target_arch = "aarch64",
            target_arch = "arm",
            target_arch = "powerpc",
            target_arch = "powerpc64",
            target_arch = "m68k"
        ))
    ))]
    {
        Some(0x20000)
    }
    #[cfg(target_os = "macos")]
    {
        Some(0x0100)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// Opens a regular file without following symlinks and verifies its identity and byte bound.
pub fn open_regular_nofollow(path: &Path, max_bytes: u64) -> Result<File> {
    let raw = path.to_string_lossy();
    ensure!(
        !raw.is_empty() && !raw.ends_with('/') && !raw.bytes().any(|b| b.is_ascii_control()),
        "invalid file path `{}`",
        path.display()
    );
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_real_dir(parent)?;
    }
    let lstat = fs::symlink_metadata(path)
        .with_context(|| format!("missing regular file {}", path.display()))?;
    ensure!(
        !lstat.file_type().is_symlink() && lstat.is_file(),
        "refusing non-regular or symlinked file {}",
        path.display()
    );

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    if let Some(flag) = unix_o_nofollow_flag() {
        opts.custom_flags(flag);
    }
    let file = opts
        .open(path)
        .with_context(|| format!("failed opening regular file {}", path.display()))?;
    let fstat = file
        .metadata()
        .with_context(|| format!("failed reading file metadata {}", path.display()))?;
    ensure!(
        fstat.is_file(),
        "opened target is not a regular file: {}",
        path.display()
    );
    #[cfg(unix)]
    ensure!(
        fstat.dev() == lstat.dev() && fstat.ino() == lstat.ino(),
        "file identity changed during open (TOCTOU detected): {}",
        path.display()
    );
    ensure!(
        fstat.len() <= max_bytes,
        "file {} exceeds maximum allowed size ({} > {} bytes)",
        path.display(),
        fstat.len(),
        max_bytes
    );
    Ok(file)
}

pub fn read_regular_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let file = open_regular_nofollow(path, max_bytes)?;
    let mut buf = Vec::new();
    let limit = max_bytes.saturating_add(1);
    file.take(limit)
        .read_to_end(&mut buf)
        .with_context(|| format!("failed reading file {}", path.display()))?;
    ensure!(
        (buf.len() as u64) <= max_bytes,
        "file {} grew past maximum allowed size ({} bytes)",
        path.display(),
        max_bytes
    );
    Ok(buf)
}

pub fn read_regular_text(path: &Path, max_bytes: u64) -> Result<String> {
    let bytes = read_regular_file(path, max_bytes)?;
    String::from_utf8(bytes).with_context(|| format!("file {} is not valid UTF-8", path.display()))
}

/// Non-mutating upfront check that `dir` names a valid non-existent leaf directory whose parent
/// is a real (non-symlinked) directory. Strips trailing `/` and `/.` so dangling symlinks cannot
/// bypass `symlink_metadata`.
pub fn validate_fresh_private_output_dir(dir: &Path) -> Result<PathBuf> {
    let raw = dir.to_string_lossy();
    ensure!(
        !raw.is_empty() && !raw.bytes().any(|b| b.is_ascii_control()),
        "output directory path must be non-empty without control characters"
    );
    let normalized = normalize_dir_for_lstat(dir);
    ensure!(
        normalized.file_name().is_some(),
        "output directory path must name a leaf directory: {}",
        dir.display()
    );
    if let Some(parent) = normalized.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_real_dir(parent)?;
    }
    match fs::symlink_metadata(&normalized) {
        Ok(_) => bail!(
            "refusing to clobber existing output directory `{}`; pass a fresh non-existent directory",
            normalized.display()
        ),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(normalized),
        Err(e) => Err(e).with_context(|| {
            format!("failed inspecting output directory {}", normalized.display())
        }),
    }
}

/// Atomically creates a brand-new private output directory (`0700` on Unix) without clobbering
/// an existing directory or traversing symlinks, returning the normalized directory path.
pub fn create_private_output_dir(dir: &Path) -> Result<PathBuf> {
    let normalized = validate_fresh_private_output_dir(dir)?;
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(&normalized)
        .with_context(|| format!("failed creating output directory {}", normalized.display()))?;
    Ok(normalized)
}

/// Writes a file atomically with `create_new(true)` (noclobber) and fd-based `fchmod` permissions.
pub fn write_file_noclobber(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let raw = path.to_string_lossy();
    ensure!(
        !raw.is_empty() && !raw.ends_with('/') && !raw.bytes().any(|b| b.is_ascii_control()),
        "invalid output file path `{}`",
        path.display()
    );
    ensure!(
        path.file_name().is_some(),
        "output path must include a filename: {}",
        path.display()
    );
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        ensure_real_dir(parent)?;
    }
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(mode);
    let mut file = opts
        .open(path)
        .with_context(|| format!("failed creating output file {}", path.display()))?;
    #[cfg(unix)]
    file.set_permissions(fs::Permissions::from_mode(mode))
        .with_context(|| format!("failed enforcing permissions on fd {}", path.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("failed writing output file {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("failed syncing output file {}", path.display()))?;
    Ok(())
}

pub struct VerifiedManifestDir {
    pub manifest_sha256: String,
    pub file_hashes: BTreeMap<String, String>,
    pub file_bytes: BTreeMap<String, Vec<u8>>,
}

/// Verifies every file listed in a canonical LF-terminated `sha256sum` manifest, enforces exact
/// directory closure (zero unlisted files, zero unlisted/empty subdirectories, zero symlinks,
/// UTF-8 paths only), and returns the verified in-memory bytes so callers never re-read from disk.
pub fn verify_and_read_sha256_manifest_dir(
    root: &Path,
    manifest_name: &str,
) -> Result<VerifiedManifestDir> {
    ensure_real_dir(root)?;
    let normalized_root = normalize_dir_for_lstat(root);
    let manifest_path = normalized_root.join(manifest_name);
    let manifest_bytes = read_regular_file(&manifest_path, MAX_MANIFEST_BYTES)
        .with_context(|| format!("missing or unreadable {manifest_name}"))?;
    ensure!(
        !manifest_bytes.is_empty()
            && manifest_bytes.ends_with(b"\n")
            && !manifest_bytes.contains(&b'\r'),
        "{manifest_name} must be non-empty LF-terminated text without CR"
    );
    let text = std::str::from_utf8(&manifest_bytes)
        .with_context(|| format!("{manifest_name} is not valid UTF-8"))?;

    let mut expected = BTreeMap::new();
    let mut expected_dirs = BTreeSet::new();
    let mut prev_name: Option<String> = None;
    for line in text.lines() {
        let (digest, rel) = line
            .split_once("  ")
            .with_context(|| format!("invalid {manifest_name} entry `{line}`"))?;
        ensure!(
            is_lower_hex(digest, 64),
            "invalid SHA-256 hex digest in {manifest_name}: `{digest}`"
        );
        ensure!(
            !rel.is_empty()
                && !rel.contains('\\')
                && !rel.starts_with('/')
                && rel != manifest_name
                && Path::new(rel)
                    .components()
                    .all(|c| matches!(c, Component::Normal(_))),
            "invalid relative path in {manifest_name}: `{rel}`"
        );
        if let Some(ref prev) = prev_name {
            ensure!(
                rel > prev.as_str(),
                "{manifest_name} entries must be strictly sorted and unique (`{rel}` after `{prev}`)"
            );
        }
        prev_name = Some(rel.to_owned());
        let mut cur = Path::new(rel).parent();
        while let Some(parent) = cur.filter(|p| !p.as_os_str().is_empty()) {
            expected_dirs.insert(parent.to_string_lossy().replace('\\', "/"));
            cur = parent.parent();
        }
        expected.insert(rel.to_owned(), digest.to_owned());
    }
    ensure!(!expected.is_empty(), "{manifest_name} must not be empty");

    let mut discovered_hashes = BTreeMap::new();
    let mut discovered_bytes = BTreeMap::new();
    let mut discovered_dirs = BTreeSet::new();
    collect_regular_files_recursive(
        &normalized_root,
        &normalized_root,
        manifest_name,
        &mut discovered_hashes,
        &mut discovered_bytes,
        &mut discovered_dirs,
    )?;

    for dir_rel in &discovered_dirs {
        ensure!(
            expected_dirs.contains(dir_rel),
            "unexpected unlisted or empty subdirectory `{dir_rel}` in frozen directory (not covered by {manifest_name})"
        );
    }
    for (rel, expected_hash) in &expected {
        let Some(actual_hash) = discovered_hashes.get(rel) else {
            bail!("missing checksummed file `{rel}` listed in {manifest_name}");
        };
        ensure!(
            actual_hash == expected_hash,
            "SHA-256 mismatch for `{rel}` (expected {expected_hash}, got {actual_hash}); restore frozen inputs"
        );
    }
    for rel in discovered_hashes.keys() {
        ensure!(
            expected.contains_key(rel),
            "unexpected unlisted file `{rel}` in frozen directory (not in {manifest_name})"
        );
    }

    Ok(VerifiedManifestDir {
        manifest_sha256: sha256_hex(&manifest_bytes),
        file_hashes: expected,
        file_bytes: discovered_bytes,
    })
}

#[cfg(test)]
pub fn verify_sha256_manifest_dir(
    root: &Path,
    manifest_name: &str,
) -> Result<(String, BTreeMap<String, String>)> {
    let verified = verify_and_read_sha256_manifest_dir(root, manifest_name)?;
    Ok((verified.manifest_sha256, verified.file_hashes))
}

fn collect_regular_files_recursive(
    root: &Path,
    dir: &Path,
    manifest_name: &str,
    out_hashes: &mut BTreeMap<String, String>,
    out_bytes: &mut BTreeMap<String, Vec<u8>>,
    out_dirs: &mut BTreeSet<String>,
) -> Result<()> {
    let entries =
        fs::read_dir(dir).with_context(|| format!("failed reading directory {}", dir.display()))?;
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .with_context(|| format!("failed inspecting {}", path.display()))?;
        ensure!(
            !meta.file_type().is_symlink(),
            "refusing symlink inside frozen directory: {}",
            path.display()
        );
        let rel_path = path
            .strip_prefix(root)
            .context("internal path prefix mismatch")?;
        let rel = rel_path
            .to_str()
            .with_context(|| format!("non-UTF-8 path inside frozen directory: {}", path.display()))?
            .replace('\\', "/");
        if meta.is_dir() {
            out_dirs.insert(rel);
            collect_regular_files_recursive(
                root,
                &path,
                manifest_name,
                out_hashes,
                out_bytes,
                out_dirs,
            )?;
        } else if meta.is_file() {
            if rel == manifest_name {
                continue;
            }
            let bytes = read_regular_file(&path, MAX_DATASET_FILE_BYTES)?;
            let digest = sha256_hex(&bytes);
            out_hashes.insert(rel.clone(), digest);
            out_bytes.insert(rel, bytes);
        } else {
            bail!(
                "refusing special file inside frozen directory: {}",
                path.display()
            );
        }
    }
    Ok(())
}

/// Formats a sorted LF-terminated `sha256sum` manifest from relative-path -> digest entries.
pub fn format_sha256_manifest(entries: &BTreeMap<String, String>) -> String {
    let mut out = String::new();
    for (rel, digest) in entries {
        out.push_str(digest);
        out.push_str("  ");
        out.push_str(rel);
        out.push('\n');
    }
    out
}
