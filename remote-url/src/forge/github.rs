//! `packages/source-control-github/src/shared/definition.ts`.

use super::{Provider, dotted_label};
use crate::host::RemoteHost;

pub const KIND: &str = "github";
pub const PUBLIC_HOST: &str = "github.com";

fn is_github_host(hostname: &str) -> bool {
    let host = hostname.to_lowercase();
    host == PUBLIC_HOST || host.ends_with(".ghe.com") || dotted_label(&host, "github")
}

/// `*.ghe.com` is GitHub Enterprise Cloud with data residency.
pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    let hostname = remote.hostname.as_str();
    is_github_host(hostname).then(|| Provider {
        kind: KIND,
        name: if hostname == PUBLIC_HOST {
            "GitHub"
        } else {
            "GitHub Self-Hosted"
        }
        .into(),
        base_url: format!("https://{}", remote.host),
    })
}
