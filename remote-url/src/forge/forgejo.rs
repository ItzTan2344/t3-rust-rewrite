//! `packages/source-control-forgejo/src/shared/definition.ts`.

use std::sync::LazyLock;

use regex::Regex;

use super::{Provider, dotted_label};
use crate::host::RemoteHost;

pub const KIND: &str = "forgejo";
pub const PUBLIC_HOST: &str = "codeberg.org";

pub fn is_forgejo_host(hostname: &str) -> bool {
    let host = hostname.to_lowercase();
    host == PUBLIC_HOST || dotted_label(&host, "forgejo") || dotted_label(&host, "gitea")
}

static HTTP_SCHEME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^https?:").unwrap());

/// `Err` where the original's `new URL(remoteUrl)` throws.
pub fn recognize(remote: &RemoteHost) -> Result<Option<Provider>, String> {
    if !is_forgejo_host(&remote.hostname) {
        return Ok(None);
    }
    let base_url = if HTTP_SCHEME.is_match(&remote.remote_url) {
        url::Url::parse(&remote.remote_url)
            .map_err(|_| "TypeError: Invalid URL".to_string())?
            .origin()
            .ascii_serialization()
    } else {
        format!("https://{}", remote.host)
    };
    Ok(Some(Provider {
        kind: KIND,
        name: "Forgejo".into(),
        base_url,
    }))
}
