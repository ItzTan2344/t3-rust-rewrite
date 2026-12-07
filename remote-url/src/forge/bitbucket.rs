//! `packages/source-control-bitbucket/src/shared/definition.ts`.

use std::sync::LazyLock;

use regex::Regex;

use super::{Provider, dotted_label};
use crate::host::RemoteHost;

pub const KIND: &str = "bitbucket";
pub const PUBLIC_HOST: &str = "bitbucket.org";

// Bitbucket Cloud clones over SSH from these hosts but names every repository on `bitbucket.org`.
static CLOUD_SSH_HOST_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:alt)?ssh\.bitbucket\.org/([^/]+/[^/]+)$").unwrap());

fn canonical_repository_key(key: &str) -> Option<String> {
    CLOUD_SSH_HOST_KEY
        .captures(key)
        .map(|m| format!("{PUBLIC_HOST}/{}", &m[1]))
}

pub fn repository_key_from_remote(key: &str) -> Option<String> {
    canonical_repository_key(key)
        .map(|key| key.strip_suffix(".git").map_or(key.clone(), str::to_string))
}

/// Cloud also clones from `ssh.bitbucket.org` and `altssh.bitbucket.org`.
pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    let hostname = remote.hostname.as_str();
    if hostname == PUBLIC_HOST || hostname.ends_with(".bitbucket.org") {
        return Some(Provider {
            kind: KIND,
            name: "Bitbucket".into(),
            base_url: format!("https://{PUBLIC_HOST}"),
        });
    }
    dotted_label(hostname, "bitbucket").then(|| Provider {
        kind: KIND,
        name: "Bitbucket Self-Hosted".into(),
        base_url: format!("https://{}", remote.host),
    })
}
