//! `packages/source-control-azure-devops/src/shared/definition.ts`.

use std::sync::LazyLock;

use regex::Regex;

use super::Provider;
use crate::host::RemoteHost;

pub const KIND: &str = "azure-devops";
pub const PUBLIC_HOST: Option<&str> = None;

/// `ssh.dev.azure.com` is the default SSH clone host, so any `*.dev.azure.com` subdomain is Azure.
pub fn is_azure_hostname(hostname: &str) -> bool {
    hostname == "dev.azure.com"
        || hostname.ends_with(".dev.azure.com")
        || hostname.ends_with(".visualstudio.com")
}

static SSH_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(ssh\.dev\.azure\.com|vs-ssh\.visualstudio\.com)/v3/([^/]+)/([^/]+)/([^/]+)$")
        .unwrap()
});

/// Azure names one repository `v3/{org}/{project}/{repo}` over SSH and `{org}/{project}/_git/{repo}` on the web.
pub fn repository_key_from_remote(key: &str) -> Option<String> {
    let Some(m) = SSH_KEY.captures(key) else {
        // Azure takes a name as written, so its keys keep the `.git` other hosts drop.
        return is_azure_hostname(key.split('/').next().unwrap_or("")).then(|| key.to_string());
    };
    let (organization, project, repository) = (&m[2], &m[3], &m[4]);
    Some(if &m[1] == "ssh.dev.azure.com" {
        format!("dev.azure.com/{organization}/{project}/_git/{repository}")
    } else {
        format!("{organization}.visualstudio.com/{project}/_git/{repository}")
    })
}

pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    is_azure_hostname(&remote.hostname).then(|| Provider {
        kind: KIND,
        name: "Azure DevOps".into(),
        base_url: format!("https://{}", remote.host),
    })
}
