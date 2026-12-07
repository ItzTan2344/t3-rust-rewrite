//! The Rust port of the source control registry calls repository identity makes
//! (`packages/source-control-definitions/src/remoteIdentityEntry.ts`). The registry is
//! `remote-url::registry`; each host's rules are `remote-url::forge`, gated per host (`forge-*-rs`).

#![forbid(unsafe_code)]

use remote_url::host::remote_host;
pub use remote_url::registry::*;
use serde_json::json;

/// Port of `parseGitRemoteHost`.
pub fn parse_git_remote_host(remote_url: String) -> Result<Option<String>, String> {
    Ok(remote_host(&remote_url).map(|r| {
        json!({"remoteUrl": r.remote_url, "host": r.host, "hostname": r.hostname}).to_string()
    }))
}

/// Port of `recognizeRemote`.
pub fn recognize_remote(remote_url: String) -> Result<Option<String>, String> {
    Ok(recognize(&remote_url)?
        .map(|p| json!({"kind": p.kind, "name": p.name, "baseUrl": p.base_url}).to_string()))
}

/// Port of `repositoryKeyFromRemote`.
pub fn repository_key_from_remote(remote_url: String) -> Result<String, String> {
    Ok(repository_key(&remote_url))
}

/// Port of `publicHostKind`.
pub fn public_host_kind(hostname: String) -> Result<Option<String>, String> {
    Ok(public_host(&hostname).map(str::to_string))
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
