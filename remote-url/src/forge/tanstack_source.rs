//! `packages/source-control-tanstack-source/src/shared/definition.ts`.

use std::sync::LazyLock;

use regex::Regex;

use super::Provider;
use crate::host::RemoteHost;

pub const KIND: &str = "tanstack-source";
pub const TANSTACK_SOURCE_HOST: &str = "source.tanstack.com";
pub const PUBLIC_HOST: &str = TANSTACK_SOURCE_HOST;

fn is_tanstack_source_host(hostname: &str) -> bool {
    hostname.to_lowercase() == TANSTACK_SOURCE_HOST
}

// Remote parsing spells the owner's `@` percent-encoded.
static OWNER_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^source\.tanstack\.com/(?:@|%40)([^/@%]+/[^/]+)$").unwrap());

/// Keys drop the owner's `@`, so a project's repository is `owner/name` as the API names it.
pub fn repository_key_from_remote(key: &str) -> Option<String> {
    let repository = OWNER_KEY.captures(key)?.get(1)?.as_str();
    Some(format!(
        "{TANSTACK_SOURCE_HOST}/{}",
        repository.strip_suffix(".git").unwrap_or(repository)
    ))
}

pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    is_tanstack_source_host(&remote.hostname).then(|| Provider {
        kind: KIND,
        name: "TanStack Source".into(),
        base_url: format!("https://{TANSTACK_SOURCE_HOST}"),
    })
}
