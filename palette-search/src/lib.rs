//! The Rust port of the palette search the server runs (`packages/shared/src/paletteSearch.ts`),
//! over JS strings as UTF-16 units so offsets match the original. Gated through
//! `palettesearch-rs` (scaffold entry `packages/shared/src/paletteSearchEntry.ts`).

#![forbid(unsafe_code)]

pub mod fields;
pub mod messages;
pub mod score;
pub mod snippet;
mod tables;
pub mod text;
pub mod timsort;

pub use fields::{Range, fold_search_query};
pub use messages::{MessageMatch, MessageMatcher, MessageTokens, message_search_tokens};
pub use score::*;
