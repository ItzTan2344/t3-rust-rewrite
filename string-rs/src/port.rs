//! The Rust port of `packages/shared/src/String.ts`.

#![forbid(unsafe_code)]

#[path = "tables.rs"]
mod tables;

const ZWJ: char = '\u{200d}';

fn in_table(table: &[(u32, u32)], c: char) -> bool {
    let c = u32::from(c);
    table
        .binary_search_by(|&(lo, hi)| {
            if hi < c {
                std::cmp::Ordering::Less
            } else if lo > c {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

/// `REGEX.test(s)` for the single-character (or empty) strings the original tests.
fn test(table: &[(u32, u32)], s: Option<char>) -> bool {
    s.is_some_and(|c| in_table(table, c))
}

/// JS `trim` whitespace.
fn is_js_space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

fn hangul_syllable_type(c: Option<char>) -> &'static str {
    let code = c.map_or(0, u32::from);
    // Every 28th precomposed syllable from U+AC00 has no final consonant.
    if (0xac00..=0xd7a3).contains(&code) {
        return if (code - 0xac00).is_multiple_of(28) {
            "LV"
        } else {
            "LVT"
        };
    }
    if test(tables::HANGUL_L, c) {
        "L"
    } else if test(tables::HANGUL_V, c) {
        "V"
    } else if test(tables::HANGUL_T, c) {
        "T"
    } else {
        ""
    }
}

/// `HANGUL_JOIN.test(`${a} ${b}`)`.
fn hangul_join(a: &str, b: &str) -> bool {
    matches!(
        (a, b),
        ("L", "L" | "V" | "LV" | "LVT") | ("LV" | "V", "V" | "T") | ("LVT" | "T", "T")
    )
}

fn trim_cut(prefix: &str, next: &str) -> String {
    let trimmed = prefix.trim_end_matches(is_js_space);
    let after = if trimmed.len() < prefix.len() {
        &prefix[trimmed.len()..]
    } else {
        next
    };
    let c = after.chars().next();
    let Some(c) = c else {
        return trimmed.to_string();
    };
    if in_table(tables::CONTROL, c)
        && !in_table(tables::PREPEND, c)
        && !in_table(tables::EXTENDER, c)
        && c != ZWJ
    {
        return trimmed.to_string();
    }
    let mut end = trimmed.len();
    while let Some(ch) = trimmed[..end].chars().next_back() {
        if !in_table(tables::PREPEND, ch) {
            break;
        }
        end -= ch.len_utf8();
    }
    if end == trimmed.len() {
        trimmed.to_string()
    } else {
        trim_cut(&trimmed[..end], &trimmed[end..])
    }
}

/// Port of `trimCutPrefix` (`packages/shared/src/String.ts:44`).
pub fn trim_cut_prefix(prefix: String, next: String) -> Result<String, String> {
    Ok(trim_cut(&prefix, &next))
}

/// `characters[i]` for a JS number index: only whole, in-range indices hit.
fn at(chars: &[char], i: f64) -> Option<char> {
    (i.fract() == 0.0 && i >= 0.0 && i < chars.len() as f64).then(|| chars[i as usize])
}

/// `characters.slice(0, end)` length for a JS number `end`.
fn slice_end(len: usize, end: f64) -> usize {
    let len_f = len as f64;
    let e = if end.is_nan() {
        0.0
    } else if end < 0.0 {
        (len_f + end.trunc()).max(0.0)
    } else {
        end.trunc().min(len_f)
    };
    e as usize
}

/// JS `ToNumber` for the values `maxLength` can be; `None` and `undefined` take the default.
fn max_length_number(v: Option<&serde_json::Value>) -> f64 {
    use serde_json::Value;
    match v {
        None => 50.0,
        Some(Value::Null) => 0.0,
        Some(Value::Bool(b)) => f64::from(u8::from(*b)),
        Some(Value::Number(n)) => n.as_f64().unwrap_or(f64::NAN),
        Some(Value::String(s)) => {
            let t = s.trim_matches(is_js_space);
            if t.is_empty() {
                0.0
            } else {
                t.parse().unwrap_or(f64::NAN)
            }
        }
        Some(Value::Object(o)) if o.contains_key("$undefined") => 50.0,
        Some(Value::Object(o)) => match o.get("$num").and_then(Value::as_str) {
            Some("Infinity") => f64::INFINITY, // recorded-literal: the bridge's marker for non-finite numbers
            Some("-Infinity") => f64::NEG_INFINITY, // recorded-literal: the bridge's marker for non-finite numbers
            Some("-0") => -0.0,
            _ => f64::NAN,
        },
        Some(Value::Array(_)) => f64::NAN,
    }
}

/// Port of `truncate` (`packages/shared/src/String.ts:65`).
pub fn truncate(text: String, max_length: serde_json::Value) -> Result<String, String> {
    // Only `undefined` takes the default; `null` counts as 0.
    let max_length = max_length_number(Some(&max_length));
    let trimmed = text.trim_matches(is_js_space);
    let mut end = max_length.trunc();
    let mut characters: Vec<char> = Vec::new();
    for c in trimmed.chars() {
        characters.push(c);
        if max_length >= 0.0 && characters.len() as f64 == end + 1.0 {
            break;
        }
    }
    if characters.len() as f64 <= max_length {
        return Ok(trimmed.to_string());
    }
    let ch = |i: f64| at(&characters, i);

    // GB9: a joiner always belongs to the character before it.
    while end > 0.0 && (test(tables::EXTENDER, ch(end)) || ch(end) == Some(ZWJ)) {
        end -= 1.0;
    }
    while end > 0.0
        && hangul_join(
            hangul_syllable_type(ch(end - 1.0)),
            hangul_syllable_type(ch(end)),
        )
    {
        end -= 1.0;
    }
    while end > 0.0 && test(tables::CONJUNCT_CONSONANT, ch(end)) {
        let mut start = end - 1.0;
        let mut linked = false;
        while start > 0.0 {
            let c = ch(start);
            let is_linker = test(tables::CONJUNCT_LINKER, c);
            if !is_linker && !test(tables::CONJUNCT_EXTEND, c) {
                break;
            }
            linked |= is_linker;
            start -= 1.0;
        }
        if !linked || !test(tables::CONJUNCT_CONSONANT, ch(start)) {
            break;
        }
        end = start;
    }
    while end > 0.0 {
        let joiner = end - 1.0;
        if ch(joiner) != Some(ZWJ) || !test(tables::PICTOGRAPH, ch(end)) {
            break;
        }
        let mut start = joiner - 1.0;
        while test(tables::EMOJI_EXTENDER, ch(start)) {
            start -= 1.0;
        }
        if !test(tables::PICTOGRAPH, ch(start)) {
            break;
        }
        end = start;
    }

    // Regional indicators pair up from the start of their run, so an odd count
    // before the cut means it would split a flag.
    if test(tables::REGIONAL_INDICATOR, ch(end)) {
        let mut paired = 0.0;
        while test(tables::REGIONAL_INDICATOR, ch(end - 1.0 - paired)) {
            paired += 1.0;
        }
        end -= paired % 2.0;
    }

    let prefix: String = characters[..slice_end(characters.len(), end)]
        .iter()
        .collect();
    let next: String = ch(end).map(String::from).unwrap_or_default();
    Ok(format!("{}...", trim_cut(&prefix, &next)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_flags_and_zwj_sequences_whole() {
        assert_eq!(truncate("ab🇯🇵🇯🇵".into(), 3.into()), Ok("ab...".into()));
        assert_eq!(truncate("a👩‍👧b".into(), 3.into()), Ok("a...".into()));
        assert_eq!(
            truncate("short".into(), serde_json::json!({"$undefined": true})),
            Ok("short".into())
        );
    }

    #[test]
    fn odd_lengths_follow_js_slice() {
        assert_eq!(truncate("abcdefg".into(), (-5).into()), Ok("ab...".into()));
        assert_eq!(
            truncate("abc".into(), serde_json::json!({"$num": "NaN"})),
            Ok("...".into())
        );
    }
}
