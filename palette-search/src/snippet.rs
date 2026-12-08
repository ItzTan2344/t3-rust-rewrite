//! `buildSearchSnippet` (`apps/server/src/orchestration-v2/ThreadSearch.ts`): the text shown around
//! a message match. Offsets are JS numbers, so a fraction, NaN or Infinity reads as JS reads it.
//! Gated through `threadsearch-rs`.

use icu_properties::CodePointMapData;
use icu_properties::props::{GeneralCategory, GeneralCategoryGroup};
use icu_segmenter::GraphemeClusterSegmenter;

use crate::text::{Js, code_point, js_max, js_min, space, trim};

const SNIPPET_LENGTH: f64 = 240.0;
const SNIPPET_LEAD: f64 = 24.0;
const ELLIPSIS: u16 = 0x2026;

/// `ToIntegerOrInfinity`.
fn integer(x: f64) -> f64 {
    if x.is_nan() { 0.0 } else { x.trunc() }
}

/// `text.slice(from, to)`.
fn slice(text: &[u16], from: f64, to: f64) -> &[u16] {
    let len = text.len() as f64;
    let clamp = |x: f64| {
        let i = integer(x);
        (if i < 0.0 { (len + i).max(0.0) } else { i.min(len) }) as usize
    };
    let (from, to) = (clamp(from), clamp(to));
    if from < to { &text[from..to] } else { &[] }
}

/// `text.charCodeAt(x)`, `None` for NaN.
fn char_code_at(text: &[u16], x: f64) -> Option<u16> {
    let i = integer(x);
    (i >= 0.0 && i < text.len() as f64).then(|| text[i as usize])
}

/// `text[x]`: only an integer key names a character.
fn property(text: &[u16], x: f64) -> Option<u16> {
    (x.fract() == 0.0 && x >= 0.0 && x < text.len() as f64).then(|| text[x as usize])
}

fn is_simple_grapheme(code: Option<u16>) -> bool {
    code.is_some_and(|c| c < 0x80 || (0x30a0..=0x30ff).contains(&c) || (0x4e00..=0x9fff).contains(&c))
}

fn has_simple_graphemes_around(text: &[u16], index: f64) -> bool {
    is_simple_grapheme(char_code_at(text, index - 1.0)) && is_simple_grapheme(char_code_at(text, index))
}

/// `/^[\p{Mark}\p{Emoji_Modifier}‍]/u.test(text)`.
fn attached(text: &[u16]) -> bool {
    code_point(text, 0).is_some_and(|(cp, _)| {
        cp == 0x200d
            || (0x1f3fb..=0x1f3ff).contains(&cp)
            || GeneralCategoryGroup::Mark
                .contains(CodePointMapData::<GeneralCategory>::new().get32(cp))
    })
}

/// `new Intl.Segmenter(undefined, { granularity: "grapheme" }).segment(text).containing(x)`:
/// the cluster's start and length.
fn containing(text: &[u16], x: f64) -> Option<(usize, usize)> {
    let i = integer(x);
    if i < 0.0 || i >= text.len() as f64 {
        return None;
    }
    let i = i as usize;
    let mut previous = 0;
    for boundary in GraphemeClusterSegmenter::new().segment_utf16(text) {
        if boundary > i {
            return Some((previous, boundary - previous));
        }
        previous = boundary;
    }
    None
}

/// `.replace(/\*\*|`+/g, "").replace(/\s+/g, " ").trim()`.
fn collapse(raw: &[u16]) -> Js {
    let mut stripped = Vec::with_capacity(raw.len());
    let mut i = 0;
    while let Some(&unit) = raw.get(i) {
        i += 1;
        match unit {
            0x2a if raw.get(i) == Some(&0x2a) => i += 1,
            0x60 => {}
            u => stripped.push(u),
        }
    }
    let mut out: Js = Vec::with_capacity(stripped.len());
    for u in stripped {
        if !space(u32::from(u)) {
            out.push(u);
        } else if out.last() != Some(&0x20) || out.is_empty() {
            out.push(0x20);
        }
    }
    trim(&out).to_vec()
}

/// `buildSearchSnippet(text, matchStart)`.
pub fn build_search_snippet(text: &[u16], match_start: f64) -> Js {
    let len = text.len() as f64;
    let mut start = js_max(0.0, match_start - SNIPPET_LEAD);
    let word_start = slice(text, start, match_start)
        .iter()
        .position(|&u| space(u32::from(u)));
    if start > 0.0
        && let Some(word_start) = word_start
    {
        start += word_start as f64 + 1.0;
    }
    while start < match_start
        && (char_code_at(text, start).is_some_and(|c| (0xdc00..=0xdfff).contains(&c))
            || attached(slice(text, start, start + 2.0)))
    {
        start += 1.0;
    }
    if start > 0.0 && start < len && !has_simple_graphemes_around(text, start) {
        let mut segment_start = start;
        while segment_start > 0.0 && !has_simple_graphemes_around(text, segment_start) {
            segment_start -= 1.0;
        }
        let segment_end = js_min(len, start + SNIPPET_LENGTH * 2.0);
        if let Some((index, length)) =
            containing(slice(text, segment_start, segment_end), start - segment_start)
            && (index as f64) < start - segment_start
        {
            let grapheme_start = segment_start + index as f64;
            let after_grapheme = grapheme_start + length as f64;
            if after_grapheme <= match_start {
                start = after_grapheme;
            } else if match_start - grapheme_start <= SNIPPET_LEAD {
                start = grapheme_start;
            }
        }
    }
    let mut raw_end = js_min(len, start + SNIPPET_LENGTH * 2.0);
    if raw_end < len {
        if property(text, raw_end - 1.0) == Some(0x0d) && property(text, raw_end) == Some(0x0a) {
            raw_end += 1.0;
        } else if !has_simple_graphemes_around(text, raw_end)
            && let Some((index, length)) = containing(
                slice(text, start, raw_end + SNIPPET_LENGTH),
                raw_end - start - 1.0,
            )
        {
            raw_end = start + (index + length) as f64;
        }
    }
    let shown = collapse(slice(text, start, raw_end));
    let mut end = shown.len().min(SNIPPET_LENGTH as usize - 2);
    if end < shown.len() && !has_simple_graphemes_around(&shown, end as f64) {
        end = containing(&shown, end as f64).map_or(end, |(index, _)| index);
    }
    let cut = end < shown.len() || raw_end < len;
    let mut out = Vec::with_capacity(end + 2);
    if start > 0.0 {
        out.push(ELLIPSIS);
    }
    out.extend_from_slice(&shown[..end]);
    if cut {
        out.push(ELLIPSIS);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::build_search_snippet;
    use crate::text::{js, string};

    fn snippet(text: &str, at: f64) -> String {
        string(&build_search_snippet(&js(text), at))
    }

    #[test]
    fn cuts_at_a_word_before_the_match_and_collapses_marks() {
        let text = format!("{} the **match** `here`\r\n\r\nnext", "word ".repeat(10));
        assert_eq!(snippet(&text, 55.0), "…word word word the match here next");
        assert_eq!(snippet("a b", f64::NAN), "");
        assert_eq!(snippet("ab", f64::INFINITY), "…");
    }

    #[test]
    fn never_starts_inside_a_cluster() {
        let text = format!("{}👨‍👩‍👧‍👦match", "x".repeat(25));
        assert_eq!(snippet(&text, 36.0), "…xxxxxxxxxxxxx👨‍👩‍👧‍👦match");
        assert_eq!(snippet("a   b", 5.0), "a b");
    }
}
