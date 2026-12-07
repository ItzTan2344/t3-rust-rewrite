//! The Rust port of the source control registry calls repository identity makes
//! (`packages/source-control-definitions/src/remoteIdentityEntry.ts`). Each host's rules are in
//! `remote-url::forge`, ported and gated per host (`forge-*-rs`).

#![forbid(unsafe_code)]

use std::sync::LazyLock;

use codec_rs::js::js_trim;
use regex::Regex;
use remote_url::forge::{
    Provider, azure_devops, bitbucket, cursor_origin, forgejo, gitcafe, github, gitlab,
    tanstack_source,
};
use remote_url::host::{RemoteHost, remote_host};
use serde_json::json;

/// JS `\s` inside a character class.
const S: &str = r"\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";

/// Port of `parseGitRemoteHost`.
pub fn parse_git_remote_host(remote_url: String) -> Result<Option<String>, String> {
    Ok(remote_host(&remote_url).map(|r| {
        json!({"remoteUrl": r.remote_url, "host": r.host, "hostname": r.hostname}).to_string()
    }))
}

/// `recognizeRemotesIn`: GitCafe, TanStack Source and Origin before the any-host rules.
fn recognize_known(remote: &RemoteHost) -> Result<Option<Provider>, String> {
    let first = gitcafe::recognize(remote)
        .or_else(|| tanstack_source::recognize(remote))
        .or_else(|| cursor_origin::recognize(remote));
    if first.is_some() {
        return Ok(first);
    }
    if let Some(provider) = forgejo::recognize(remote)? {
        return Ok(Some(provider));
    }
    Ok(github::recognize(remote)
        .or_else(|| gitlab::recognize(remote))
        .or_else(|| azure_devops::recognize(remote))
        .or_else(|| bitbucket::recognize(remote)))
}

/// The registry's `recognizeRemote`: a known host, else `unknownRemoteProvider`.
pub fn recognize(remote_url: &str) -> Result<Option<Provider>, String> {
    let Some(remote) = remote_host(remote_url) else {
        return Ok(None);
    };
    Ok(Some(recognize_known(&remote)?.unwrap_or_else(|| {
        Provider {
            kind: "unknown", // recorded-literal: `unknownRemoteProvider` in source-control-core
            base_url: format!("https://{}", remote.host), // recorded-literal: `unknownRemoteProvider` in source-control-core
            name: remote.host,
        }
    })))
}

/// Port of `recognizeRemote`.
pub fn recognize_remote(remote_url: String) -> Result<Option<String>, String> {
    Ok(recognize(&remote_url)?
        .map(|p| json!({"kind": p.kind, "name": p.name, "baseUrl": p.base_url}).to_string()))
}

/// The registry's `repositoryKeyFromRemote`: a host's own spelling, in definition order, else
/// the normalized remote.
pub fn repository_key(remote_url: &str) -> String {
    let key = remote_url::git::normalize(remote_url);
    let Some((host, path)) = remote_url::git::parse_remote(remote_url, true) else {
        return key;
    };
    let written = format!("{host}/{path}");
    gitlab::repository_key_from_remote(&written)
        .or_else(|| tanstack_source::repository_key_from_remote(&written))
        .or_else(|| bitbucket::repository_key_from_remote(&written))
        .or_else(|| azure_devops::repository_key_from_remote(&written))
        .unwrap_or(key)
}

/// Port of `repositoryKeyFromRemote`.
pub fn repository_key_from_remote(remote_url: String) -> Result<String, String> {
    Ok(repository_key(&remote_url))
}

/// `findByPublicHost`, in definition order.
pub fn public_host(hostname: &str) -> Option<&'static str> {
    let host = hostname.to_lowercase();
    [
        (github::PUBLIC_HOST, github::KIND),
        (cursor_origin::PUBLIC_HOST, cursor_origin::KIND),
        (gitlab::PUBLIC_HOST, gitlab::KIND),
        (gitcafe::PUBLIC_HOST, gitcafe::KIND),
        (tanstack_source::PUBLIC_HOST, tanstack_source::KIND),
        (forgejo::PUBLIC_HOST, forgejo::KIND),
        (bitbucket::PUBLIC_HOST, bitbucket::KIND),
    ]
    .into_iter()
    .find_map(|(public, kind)| (public == host).then_some(kind))
}

/// Port of `publicHostKind`.
pub fn public_host_kind(hostname: String) -> Result<Option<String>, String> {
    Ok(public_host(&hostname).map(str::to_string))
}

static SCHEME_URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?:ssh|https?|git)://").unwrap());
static REPOSITORY_PATH: LazyLock<fancy_regex::Regex> = LazyLock::new(|| {
    fancy_regex::Regex::new(&format!(
        r"(?i)^(?:[^@/:{S}]+@[^:/{S}]+:/?|[^@:/\x5C{S}]{{2,}}:(?!:)/?|(?:ssh|https?|git)://[^/{S}]+/)((?:[^/{S}]+(?: +[^/{S}]+)*/)+[^/{S}]+?(?: +[^/{S}]+?)*)(?:\.git)?/?$"
    ))
    .unwrap()
});

pub fn repository_path(url: Option<&str>) -> Option<String> {
    let remote = url.map_or("", js_trim);
    let trimmed = if SCHEME_URL.is_match(remote) {
        remote.split(['?', '#']).next().unwrap_or("")
    } else {
        remote
    };
    if trimmed.is_empty() {
        return None;
    }
    let captures = REPOSITORY_PATH.captures(trimmed).ok().flatten()?;
    let path = js_trim(captures.get(1)?.as_str());
    (!path.is_empty()).then(|| path.to_string())
}

/// Port of `repositoryPathFromRemoteUrl`.
pub fn repository_path_from_remote_url(url: Option<String>) -> Result<Option<String>, String> {
    Ok(repository_path(url.as_deref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_recognizes_remotes() {
        assert_eq!(
            repository_key("git@ssh.dev.azure.com:v3/Org/Proj/Repo"),
            "dev.azure.com/org/proj/_git/repo"
        );
        assert_eq!(
            recognize("git@github.com:o/r").unwrap().unwrap().kind,
            "github"
        );
        assert_eq!(
            recognize("https://x.example/o/r").unwrap().unwrap().kind,
            "unknown"
        );
        assert_eq!(
            repository_path(Some("git@github.com:o/r.git")).as_deref(),
            Some("o/r")
        );
        assert_eq!(public_host("GitHub.com"), Some("github"));
    }
}
