//! `packages/source-control-gitcafe/src/shared/definition.ts`.

use super::Provider;
use crate::host::RemoteHost;

pub const KIND: &str = "gitcafe";
pub const PUBLIC_HOST: &str = "git.cafe";
const GITCAFE_HOSTS: [&str; 2] = ["git.cafe", "staging.git.cafe"];

pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    let hostname = remote.hostname.as_str();
    GITCAFE_HOSTS.contains(&hostname).then(|| Provider {
        kind: KIND,
        name: "GitCafe".into(),
        base_url: format!("https://{hostname}"),
    })
}
