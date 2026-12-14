use crate::dlp::{scan_text, DlpScanMode};
use agent_swarm_core::{McpServerSpec, McpTransportSpec};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{self, ErrorKind, Read};
use std::path::{Component, Path, PathBuf};
use url::Url;

pub(crate) const MAX_STAGED_SKILL_FILES: usize = 256;
pub(crate) const MAX_STAGED_SKILL_TOTAL_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_STAGED_SKILL_SINGLE_FILE_BYTES: usize = 512 * 1024;
pub(crate) const MAX_STAGED_SKILL_DEPTH: usize = 8;

/// Normalizes a configured QuantVibe base URL to the platform MCP endpoint.
///
/// When the URL path is empty or `/`, `/api/v1/platform/mcp` is appended; otherwise the configured
/// path is preserved without trailing slashes.
pub(crate) fn normalize_platform_mcp_url(base: &str) -> String {
    let trimmed = base.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(mut parsed) = Url::parse(trimmed) {
        let path = parsed.path();
        if path.is_empty() || path == "/" {
            parsed.set_path("/api/v1/platform/mcp");
            return parsed.to_string().trim_end_matches('/').to_string();
        }
        return parsed.to_string().trim_end_matches('/').to_string();
    }
    if trimmed.matches('/').count() <= 2 {
        format!("{trimmed}/api/v1/platform/mcp")
    } else {
        trimmed.to_string()
    }
}

/// Builds the remote HTTP [`McpServerSpec`] named `"quantvibe"` for `agent-swarm`.
///
/// Only passes `Authorization: Bearer <token>` in HTTP headers when `api_key` is non-empty; never
/// leaks tokens into child process environment maps.
pub(crate) fn build_quantvibe_http_mcp_spec(
    base_or_mcp_url: &str,
    api_key: Option<&str>,
) -> McpServerSpec {
    let url = normalize_platform_mcp_url(base_or_mcp_url);
    let mut headers = BTreeMap::new();
    if let Some(key) = api_key.map(str::trim).filter(|s| !s.is_empty()) {
        headers.insert("Authorization".to_string(), format!("Bearer {key}"));
    }
    McpServerSpec {
        name: "quantvibe".to_string(),
        transport: McpTransportSpec::Http { url, headers },
    }
}

/// Splits `QUANT_SKILLS_DIRS` (colon- or comma-separated) and stages regular UTF-8 files into
/// `dest_skills_dir` with owner-only `0o600` permissions.
///
/// Rejects path traversal (`..`), non-UTF-8 files, DLP secret hits, and oversized/deep skill
/// trees; skips dotfiles (`.env`, `.git*`), missing roots, and symlinks without following them.
pub(crate) fn stage_skills_from_dirs(raw_dirs: &str, dest_skills_dir: &Path) -> io::Result<usize> {
    let mut file_count = 0usize;
    let mut total_bytes = 0usize;
    let mut seen_roots = HashSet::new();

    for entry in raw_dirs.split([':', ',']) {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let root = Path::new(trimmed);
        if root.components().any(|c| matches!(c, Component::ParentDir)) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("skill directory path must not contain `..`: {trimmed}"),
            ));
        }
        let Ok(sym_meta) = fs::symlink_metadata(root) else {
            continue;
        };
        if sym_meta.file_type().is_symlink() || !sym_meta.is_dir() {
            continue;
        }
        let canon = fs::canonicalize(root)?;
        if !seen_roots.insert(canon.clone()) {
            continue;
        }
        fs::create_dir_all(dest_skills_dir)?;
        stage_dir_recursive(
            &canon,
            &canon,
            dest_skills_dir,
            0,
            &mut file_count,
            &mut total_bytes,
        )?;
    }

    Ok(file_count)
}

fn open_regular_file_nofollow(path: &Path) -> io::Result<fs::File> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Linux / BSD / macOS O_NOFOLLOW flag checks: avoid adding `libc` dep to public manifest.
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
    let file = opts.open(path)?;
    let fmeta = file.metadata()?;
    if !fmeta.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "staged skill entry `{}` is not a regular file",
                path.display()
            ),
        ));
    }
    Ok(file)
}

fn stage_dir_recursive(
    root_canon: &Path,
    cur_dir: &Path,
    dest_skills_dir: &Path,
    depth: usize,
    file_count: &mut usize,
    total_bytes: &mut usize,
) -> io::Result<()> {
    if depth > MAX_STAGED_SKILL_DEPTH {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("staged skill directory depth limit ({MAX_STAGED_SKILL_DEPTH}) exceeded"),
        ));
    }
    let mut entries: Vec<PathBuf> = fs::read_dir(cur_dir)?
        .filter_map(|res| res.ok().map(|e| e.path()))
        .collect();
    entries.sort();

    for src_path in entries {
        let Some(name) = src_path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let meta = fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_symlink() {
            tracing::warn!(
                path = %src_path.display(),
                "skipping symlink while staging Codex skills"
            );
            continue;
        }
        let rel = src_path
            .strip_prefix(root_canon)
            .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))?;
        let dst_path = dest_skills_dir.join(rel);

        if meta.is_dir() {
            fs::create_dir_all(&dst_path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&dst_path, fs::Permissions::from_mode(0o755))?;
            }
            stage_dir_recursive(
                root_canon,
                &src_path,
                dest_skills_dir,
                depth + 1,
                file_count,
                total_bytes,
            )?;
        } else if meta.is_file() {
            if *file_count >= MAX_STAGED_SKILL_FILES {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("staged skill file limit ({MAX_STAGED_SKILL_FILES}) exceeded"),
                ));
            }
            let file = open_regular_file_nofollow(&src_path)?;
            let mut bytes = Vec::new();
            file.take((MAX_STAGED_SKILL_SINGLE_FILE_BYTES + 1) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() > MAX_STAGED_SKILL_SINGLE_FILE_BYTES {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "staged skill file `{}` exceeds {} bytes",
                        rel.display(),
                        MAX_STAGED_SKILL_SINGLE_FILE_BYTES
                    ),
                ));
            }
            let next_total = total_bytes.checked_add(bytes.len()).ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidInput, "staged skills size overflow")
            })?;
            if next_total > MAX_STAGED_SKILL_TOTAL_BYTES {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "staged skills total size exceeds {MAX_STAGED_SKILL_TOTAL_BYTES} bytes"
                    ),
                ));
            }

            let text = std::str::from_utf8(&bytes).map_err(|_| {
                io::Error::new(
                    ErrorKind::InvalidData,
                    format!("staged skill file `{}` must be valid UTF-8", rel.display()),
                )
            })?;
            let dlp = scan_text(text, DlpScanMode::ConfigFile);
            if !dlp.passed {
                let rule_ids: Vec<&str> =
                    dlp.violations.iter().map(|v| v.rule_id.as_str()).collect();
                return Err(io::Error::new(
                    ErrorKind::PermissionDenied,
                    format!(
                        "staged skill file `{}` blocked by DLP ({})",
                        rel.display(),
                        rule_ids.join(", ")
                    ),
                ));
            }

            if let Some(parent) = dst_path.parent() {
                fs::create_dir_all(parent)?;
            }
            if dst_path.exists() {
                let _ = fs::remove_file(&dst_path);
            }
            fs::write(&dst_path, &bytes)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&dst_path, fs::Permissions::from_mode(0o600))?;
            }
            *file_count += 1;
            *total_bytes = next_total;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn normalize_platform_mcp_url_appends_only_when_empty_or_root() {
        assert_eq!(
            normalize_platform_mcp_url("https://mcp.quantvibe.app"),
            "https://mcp.quantvibe.app/api/v1/platform/mcp"
        );
        assert_eq!(
            normalize_platform_mcp_url("https://mcp.quantvibe.app/"),
            "https://mcp.quantvibe.app/api/v1/platform/mcp"
        );
        assert_eq!(
            normalize_platform_mcp_url("https://mcp.quantvibe.app/api/v1/platform/mcp"),
            "https://mcp.quantvibe.app/api/v1/platform/mcp"
        );
        assert_eq!(
            normalize_platform_mcp_url("https://mcp.quantvibe.app/custom/mcp/"),
            "https://mcp.quantvibe.app/custom/mcp"
        );
    }

    #[test]
    fn build_quantvibe_http_mcp_spec_sets_bearer_only_when_present() {
        let with_key = build_quantvibe_http_mcp_spec("https://mcp.quantvibe.app", Some("qv_test"));
        assert_eq!(with_key.name, "quantvibe");
        match with_key.transport {
            McpTransportSpec::Http { url, headers } => {
                assert_eq!(url, "https://mcp.quantvibe.app/api/v1/platform/mcp");
                assert_eq!(
                    headers.get("Authorization").map(String::as_str),
                    Some("Bearer qv_test")
                );
            }
            other => panic!("expected Http transport, got {other:?}"),
        }

        let no_key = build_quantvibe_http_mcp_spec("http://127.0.0.1:9000/mcp", None);
        match no_key.transport {
            McpTransportSpec::Http { url, headers } => {
                assert_eq!(url, "http://127.0.0.1:9000/mcp");
                assert!(headers.is_empty());
            }
            other => panic!("expected Http transport, got {other:?}"),
        }
    }

    #[test]
    fn stage_skills_copies_regular_files_rejects_traversal_and_skips_symlinks_and_dotfiles() {
        let src = TempDir::new().unwrap();
        let dest = TempDir::new().unwrap();
        let skill_dir = src.path().join("alpha-skill");
        fs::create_dir_all(&skill_dir).unwrap();
        fs::write(skill_dir.join("SKILL.md"), "# Alpha Skill\nRead-only.").unwrap();
        fs::write(skill_dir.join(".env"), "IGNORED=1").unwrap();

        #[cfg(unix)]
        {
            let outside = TempDir::new().unwrap();
            let secret = outside.path().join("outside.txt");
            fs::write(&secret, "secret").unwrap();
            std::os::unix::fs::symlink(&secret, skill_dir.join("link.txt")).unwrap();
        }

        let dest_skills = dest.path().join("skills");
        let count = stage_skills_from_dirs(src.path().to_str().unwrap(), &dest_skills).unwrap();
        assert_eq!(count, 1);
        assert!(dest_skills.join("alpha-skill/SKILL.md").is_file());
        assert!(!dest_skills.join("alpha-skill/link.txt").exists());
        assert!(!dest_skills.join("alpha-skill/.env").exists());

        let err = stage_skills_from_dirs("../escape", &dest_skills).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn stage_skills_blocks_secrets_non_utf8_and_overwrites_duplicates_cleanly() {
        let src = TempDir::new().unwrap();
        let dest = TempDir::new().unwrap();
        let skill_dir = src.path().join("bad-skill");
        fs::create_dir_all(&skill_dir).unwrap();
        fs::write(
            skill_dir.join("SKILL.md"),
            "api_key=sk-proj-abcdefghijklmnopqrstuvwxyz0123456789",
        )
        .unwrap();
        let err = stage_skills_from_dirs(src.path().to_str().unwrap(), &dest.path().join("skills"))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);

        let bin_src = TempDir::new().unwrap();
        let bin_dir = bin_src.path().join("bin-skill");
        fs::create_dir_all(&bin_dir).unwrap();
        fs::write(bin_dir.join("SKILL.md"), [0xff, 0xfe, 0x00, 0x01]).unwrap();
        let bin_err = stage_skills_from_dirs(
            bin_src.path().to_str().unwrap(),
            &dest.path().join("skills2"),
        )
        .unwrap_err();
        assert_eq!(bin_err.kind(), ErrorKind::InvalidData);

        let r1 = TempDir::new().unwrap();
        let r2 = TempDir::new().unwrap();
        fs::create_dir_all(r1.path().join("shared")).unwrap();
        fs::create_dir_all(r2.path().join("shared")).unwrap();
        fs::write(r1.path().join("shared/SKILL.md"), "v1").unwrap();
        fs::write(r2.path().join("shared/SKILL.md"), "v2").unwrap();
        let dup_dest = dest.path().join("skills3");
        let combined = format!("{}:{}", r1.path().display(), r2.path().display());
        assert_eq!(stage_skills_from_dirs(&combined, &dup_dest).unwrap(), 2);
        assert_eq!(
            fs::read_to_string(dup_dest.join("shared/SKILL.md")).unwrap(),
            "v2"
        );
    }

    #[cfg(unix)]
    #[test]
    fn open_regular_file_nofollow_rejects_symlinks_directly() {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("real.md");
        fs::write(&target, "real content").unwrap();
        let link = dir.path().join("link.md");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        assert!(open_regular_file_nofollow(&target).is_ok());
        assert!(
            open_regular_file_nofollow(&link).is_err(),
            "O_NOFOLLOW must fail when opening symlink directly"
        );
    }
}
