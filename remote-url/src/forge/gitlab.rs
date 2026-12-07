//! `packages/source-control-gitlab/src/shared/definition.ts`.

use std::sync::LazyLock;

use regex::Regex;

use super::{Provider, dotted_label};
use crate::host::RemoteHost;

pub const KIND: &str = "gitlab";
pub const PUBLIC_HOST: &str = "gitlab.com";
const ALT_SSH_HOST: &str = "altssh.gitlab.com";

// GitLab.com also serves SSH on port 443 from this host but names every project on `gitlab.com`.
static ALT_SSH_HOST_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^altssh\.gitlab\.com/([^\n\r\x{2028}\x{2029}]+)$").unwrap());

fn canonical_repository_key(key: &str) -> Option<String> {
    ALT_SSH_HOST_KEY
        .captures(key)
        .map(|m| format!("{PUBLIC_HOST}/{}", &m[1]))
}

pub fn repository_key_from_remote(key: &str) -> Option<String> {
    canonical_repository_key(key)
        .map(|key| key.strip_suffix(".git").map_or(key.clone(), str::to_string))
}

pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    let hostname = remote.hostname.as_str();
    if hostname == ALT_SSH_HOST {
        return Some(Provider {
            kind: KIND,
            name: "GitLab".into(),
            base_url: format!("https://{PUBLIC_HOST}"),
        });
    }
    (hostname == PUBLIC_HOST || dotted_label(hostname, "gitlab")).then(|| Provider {
        kind: KIND,
        name: if hostname == PUBLIC_HOST {
            "GitLab"
        } else {
            "GitLab Self-Hosted"
        }
        .into(),
        base_url: format!("https://{}", remote.host),
    })
}
