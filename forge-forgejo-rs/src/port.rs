//! The Rust port of `packages/source-control-forgejo/src/shared/remoteEntry.ts`; the rules live in
//! `remote-url::forge::forgejo` so the registry port links them too.

#![forbid(unsafe_code)]

use remote_url::forge::forgejo as forge;
use serde_json::json;

/// Port of `recognizeRemote` (`recognizeRemoteWith(definition, remoteUrl)`).
pub fn recognize_remote(remote_url: String) -> Result<Option<String>, String> {
    let Some(remote) = remote_url::host::remote_host(&remote_url) else {
        return Ok(None);
    };
    Ok(forge::recognize(&remote)?
        .map(|p| json!({"kind": p.kind, "name": p.name, "baseUrl": p.base_url}).to_string()))
}

/// Port of `publicHost`.
pub fn public_host() -> Result<Option<String>, String> {
    Ok(Some(forge::PUBLIC_HOST.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignores_other_hosts() {
        assert_eq!(
            recognize_remote("https://example.com/o/r".into()).unwrap(),
            None
        );
        assert_eq!(recognize_remote(String::new()).unwrap(), None);
    }
}
