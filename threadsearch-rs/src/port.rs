//! The Rust port of `apps/server/src/orchestration-v2/threadSearchEntry.ts`. The logic lives in
//! `palette_search::snippet`, which the front door shares.

#![forbid(unsafe_code)]

use palette_search::text::js;
use serde_json::Value;

/// Port of `buildSearchSnippet` (`apps/server/src/orchestration-v2/threadSearchEntry.ts:4`).
/// A match offset inside a surrogate pair cuts it, so the snippet goes back as UTF-16.
pub fn build_search_snippet(text: String, match_start: f64) -> Result<Value, String> {
    Ok(codec_rs::js::encode_utf16(
        &palette_search::snippet::build_search_snippet(&js(&text), match_start),
    ))
}
