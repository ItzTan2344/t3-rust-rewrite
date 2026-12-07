//! The Rust port of `packages/source-control-github/src/shared/remoteEntry.ts`; the rules live in
//! `remote-url::forge::github` so the registry port links them too.

#![forbid(unsafe_code)]

use remote_url::forge::github;
use serde_json::json;

/// Port of `recognizeRemote` (`recognizeRemoteWith(definition, remoteUrl)`).
pub fn recognize_remote(remote_url: String) -> Result<Option<String>, String> {
    Ok(remote_url::host::remote_host(&remote_url)
        .and_then(|remote| github::recognize(&remote))
        .map(|p| json!({"kind": p.kind, "name": p.name, "baseUrl": p.base_url}).to_string()))
}

/// Port of `publicHost`.
pub fn public_host() -> Result<Option<String>, String> {
    Ok(Some(github::PUBLIC_HOST.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_github_hosts() {
        assert!(
            recognize_remote("git@github.com:o/r".into())
                .unwrap()
                .unwrap()
                .contains("\"GitHub\"")
        );
        assert!(
            recognize_remote("https://acme.ghe.com/o/r".into())
                .unwrap()
                .unwrap()
                .contains("Self-Hosted")
        );
        assert_eq!(
            recognize_remote("https://gitlab.com/o/r".into()).unwrap(),
            None
        );
    }
}
