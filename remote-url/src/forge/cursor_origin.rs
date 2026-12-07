//! `packages/source-control-cursor-origin/src/shared/definition.ts`.

use super::Provider;
use crate::host::RemoteHost;

pub const KIND: &str = "cursor-origin";
pub const CURSOR_ORIGIN_GIT_HOST: &str = "origin.cursor.com";
pub const CURSOR_ORIGIN_WEB_BASE_URL: &str = "https://cursor.com/codebase";
pub const PUBLIC_HOST: &str = CURSOR_ORIGIN_GIT_HOST;

pub fn recognize(remote: &RemoteHost) -> Option<Provider> {
    (remote.hostname == CURSOR_ORIGIN_GIT_HOST).then(|| Provider {
        kind: KIND,
        name: "Cursor Origin".into(),
        base_url: CURSOR_ORIGIN_WEB_BASE_URL.into(),
    })
}
