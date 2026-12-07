//! `parseGitRemoteHost` (`packages/source-control-core/src/shared/definition.ts`).

use std::sync::LazyLock;

use codec_rs::js::js_trim;
use regex::Regex;

/// A git remote's host, as hosts' `recognizeRemote` reads it.
pub struct RemoteHost {
    pub remote_url: String,
    pub host: String,
    pub hostname: String,
}

fn has_bracketed_host(text: &str) -> bool {
    let host_start = text.find("@[").map_or(0, |at| at + 1);
    text[host_start..].starts_with('[') && text[host_start + 1..].contains(']')
}

// Git's connect.c split (brackets on remote and host part) and ssh's last-"@" split.
fn scp_remote_host(remote: &str) -> Option<&str> {
    let colon = remote.find(':')?;
    if remote.contains("://") {
        return None;
    }
    if remote.find('/').is_some_and(|slash| slash < colon) {
        return None;
    }
    let user_host = &remote[..colon];
    if has_bracketed_host(remote) || has_bracketed_host(user_host) {
        return None;
    }
    if user_host.starts_with('-') || remote[colon + 1..].starts_with('-') {
        return None;
    }
    let host = match user_host.rfind('@') {
        Some(at) if at > 0 => &user_host[at + 1..],
        _ => "",
    };
    (!js_trim(host).is_empty()).then_some(host)
}

/// `URL#host` (or `#hostname` for `ssh:`), or `None` where `new URL` throws.
fn url_host(input: &str) -> Option<String> {
    let url = url::Url::parse(input).ok()?;
    let hostname = url.host_str().unwrap_or("");
    Some(match url.port() {
        Some(port) if url.scheme() != "ssh" => format!("{hostname}:{port}"),
        _ => hostname.to_string(),
    })
}

static TRAILING_PORT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r":[0-9]+$").unwrap());

pub fn remote_host(remote_url: &str) -> Option<RemoteHost> {
    let trimmed = js_trim(remote_url);
    if trimmed.is_empty() {
        return None;
    }
    let host = match scp_remote_host(trimmed)
        .map(str::to_string)
        .or_else(|| crate::scp::userless_host(trimmed))
        .filter(|host| !host.is_empty())
    {
        Some(scp) => scp.to_lowercase(),
        None => url_host(trimmed)?.to_lowercase(),
    };
    if host.is_empty() {
        return None;
    }
    let hostname = match url::Url::parse(&format!("https://{host}")) {
        Ok(url) => url.host_str().unwrap_or("").to_lowercase(),
        Err(_) => TRAILING_PORT.replace(&host, "").to_lowercase(),
    };
    Some(RemoteHost {
        remote_url: trimmed.to_string(),
        host,
        hostname,
    })
}
