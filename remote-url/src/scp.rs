use std::sync::LazyLock;

use codec_rs::js::js_trim;
use regex::Regex;

const S: &str = r"\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";

static SCP_SSH: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(&format!(r"^[^\-@/\:{S}][^/\:{S}]*@[^@:/]+:")).unwrap());
// The original's `(?!:)` after the colon is checked after matching: the host cannot hold a colon.
static USERLESS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r"^([^@:/\x5C{S}\-][^@:/\x5C{S}]+):/?(?:[^/{S}]| )+(?:/+(?:[^/{S}]| )+)*/*$"
    ))
    .unwrap()
});

pub fn userless_host(remote_url: &str) -> Option<String> {
    let trimmed = js_trim(remote_url);
    let host = USERLESS.captures(trimmed)?.get(1)?;
    if trimmed[host.end() + 1..].starts_with(':') {
        return None;
    }
    Some(host.as_str().to_string())
}

/// Port of `userlessScpRemoteHost` (`packages/shared/src/sourceControl.ts:8`).
pub fn userless_scp_remote_host(remote_url: String) -> Result<Option<String>, String> {
    Ok(userless_host(&remote_url))
}

/// Port of `isSshRemoteUrl` (`packages/shared/src/sourceControl.ts:12`).
pub fn is_ssh_remote_url(remote_url: String) -> Result<bool, String> {
    Ok(is_ssh_remote(&remote_url))
}

pub fn is_ssh_remote(remote_url: &str) -> bool {
    let trimmed = js_trim(remote_url);
    SCP_SSH.is_match(trimmed)
        || trimmed.to_lowercase().starts_with("ssh://")
        || userless_host(trimmed).is_some()
}
