use std::sync::LazyLock;

use codec_rs::js::is_js_space;
use regex::Regex;

static HELPER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([A-Za-z][A-Za-z0-9+.\-]*::)((?s:.*))$").unwrap());
static PARTS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([A-Za-z][A-Za-z0-9+.\-]*://)([^/]*)((?s:.*))$").unwrap());
static QUERY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\?[^#]*").unwrap());

/// Port of `withoutRemoteUrlCredentials` (`packages/shared/src/cloneUrl.ts:42`).
pub fn without_remote_url_credentials(url: String) -> Result<String, String> {
    Ok(strip(&url))
}

pub fn strip(url: &str) -> String {
    let trimmed = url.trim_start_matches(is_js_space);
    if let Some(helper) = HELPER.captures(trimmed) {
        return format!("{}{}", &helper[1], strip(&helper[2]));
    }
    let Some(parts) = PARTS.captures(trimmed) else {
        return trimmed.to_string();
    };
    let (scheme, authority, path) = (&parts[1], &parts[2], &parts[3]);
    let (login, host) = match authority.rfind('@') {
        Some(at) => (Some(&authority[..at]), &authority[at + 1..]),
        None => (None, authority),
    };
    let address = format!("{host}{path}");
    if !matches!(scheme, "ssh://" | "git+ssh://" | "ssh+git://") {
        return format!("{scheme}{}", QUERY.replace(&address, ""));
    }
    let user = login.map_or("", |login| login.split(':').next().unwrap_or(""));
    let at = if user.is_empty() { "" } else { "@" };
    format!("{scheme}{user}{at}{address}")
}
