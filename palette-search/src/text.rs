//! JS string semantics over UTF-16 units: the regex classes `paletteSearch.ts` tests, its fold,
//! `toLowerCase`, `normalize("NFC")`, `trim` and `\s`.

use crate::tables;

/// A JS string.
pub type Js = Vec<u16>;

pub fn js(text: &str) -> Js {
    text.encode_utf16().collect()
}

pub fn string(units: &[u16]) -> String {
    String::from_utf16_lossy(units)
}

fn in_table(table: &[(u32, u32)], cp: u32) -> bool {
    table
        .binary_search_by(|&(start, end)| {
            if end < cp {
                std::cmp::Ordering::Less
            } else if start > cp {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

/// `[\p{L}\p{N}]`.
pub fn alnum(cp: u32) -> bool {
    in_table(tables::ALPHANUMERIC, cp)
}
/// `LETTER_MARK`: a vowel sign or accent, not a variation selector.
pub fn letter_mark(cp: u32) -> bool {
    in_table(tables::LETTER_MARK, cp)
}
pub fn lower(cp: u32) -> bool {
    in_table(tables::LOWERCASE, cp)
}
pub fn upper(cp: u32) -> bool {
    in_table(tables::UPPERCASE, cp)
}
/// `\p{N}`.
pub fn digit(cp: u32) -> bool {
    in_table(tables::DIGIT, cp)
}
pub fn letter(cp: u32) -> bool {
    in_table(tables::LETTER, cp)
}
/// `\p{So}`.
pub fn symbol(cp: u32) -> bool {
    in_table(tables::SYMBOL, cp)
}
/// `COMBINING_ACCENT`.
pub fn combining_accent(cp: u32) -> bool {
    matches!(cp, 0x300..=0x36f | 0x1ab0..=0x1aff | 0x1dc0..=0x1dff | 0xfe20..=0xfe2f)
}
pub fn spaceless(cp: u32) -> bool {
    matches!(cp, 0xe00..=0xeff | 0x1000..=0x109f | 0x1780..=0x17ff)
}
pub fn join_control(cp: u32) -> bool {
    matches!(cp, 0x200c | 0x200d)
}
pub fn apostrophe(cp: u32) -> bool {
    matches!(cp, 0x27 | 0x2019)
}
pub fn is_cjk(cp: u32) -> bool {
    matches!(cp, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xf900..=0xfaff)
}
/// JS `\s`.
pub fn space(cp: u32) -> bool {
    char::from_u32(cp).is_some_and(codec_rs::js::is_js_space)
}
/// `INDEX_DROPPED_ACCENTS`.
pub const INDEX_DROPPED_ACCENTS: &[u16] = &[
    0x300, 0x301, 0x302, 0x303, 0x304, 0x306, 0x307, 0x308, 0x309, 0x30a, 0x30b, 0x30c, 0x30f,
    0x311, 0x31b, 0x323, 0x324, 0x325, 0x326, 0x327, 0x328, 0x32d, 0x32e, 0x330, 0x331,
];
pub fn dropped_accent(cp: u32) -> bool {
    u16::try_from(cp).is_ok_and(|unit| INDEX_DROPPED_ACCENTS.contains(&unit))
}

/// `text[index]` as a one-unit string tested by a class: `""` (out of range) matches nothing.
pub fn unit(text: &[u16], index: isize) -> Option<u32> {
    usize::try_from(index)
        .ok()
        .and_then(|i| text.get(i))
        .map(|&u| u32::from(u))
}

/// Whether `f` holds for `text[index]`.
pub fn at(text: &[u16], index: isize, f: fn(u32) -> bool) -> bool {
    unit(text, index).is_some_and(f)
}

/// The code point starting at `index` and its length in units, as a `u` regex reads it.
pub fn code_point(text: &[u16], index: usize) -> Option<(u32, usize)> {
    let first = *text.get(index)?;
    if (0xd800..0xdc00).contains(&first)
        && let Some(&second) = text.get(index + 1)
        && (0xdc00..0xe000).contains(&second)
    {
        let cp = 0x10000 + ((u32::from(first) - 0xd800) << 10) + (u32::from(second) - 0xdc00);
        return Some((cp, 2));
    }
    Some((u32::from(first), 1))
}

/// The code point ending right before `index`, as a `u` lookbehind reads it.
pub fn code_point_before(text: &[u16], index: usize) -> Option<u32> {
    let last = *text.get(index.checked_sub(1)?)?;
    if (0xdc00..0xe000).contains(&last) && index >= 2 && (0xd800..0xdc00).contains(&text[index - 2])
    {
        return code_point(text, index - 2).map(|(cp, _)| cp);
    }
    Some(u32::from(last))
}

/// `Array.from(text)`: code points with their start index (lone surrogates stay single units).
pub fn code_points(text: &[u16]) -> Vec<(u32, usize, usize)> {
    let mut out = Vec::with_capacity(text.len());
    let mut index = 0;
    while let Some((cp, len)) = code_point(text, index) {
        out.push((cp, index, len));
        index += len;
    }
    out
}

/// Whether a `u` regex class matches anywhere in `text`.
pub fn any_code_point(text: &[u16], f: fn(u32) -> bool) -> bool {
    code_points(text).iter().any(|&(cp, _, _)| f(cp))
}

/// `/[\u0080-￿]/.test(text)`.
pub fn non_ascii(text: &[u16]) -> bool {
    text.iter().any(|&u| u >= 0x80)
}

/// Runs of well-formed text, with lone surrogates kept as they are.
fn map_runs(text: &[u16], f: impl Fn(&str) -> String) -> Js {
    let mut out = Vec::with_capacity(text.len());
    let mut run = String::new();
    for item in char::decode_utf16(text.iter().copied()) {
        match item {
            Ok(c) => run.push(c),
            Err(lone) => {
                out.extend(f(&run).encode_utf16());
                run.clear();
                out.push(lone.unpaired_surrogate());
            }
        }
    }
    out.extend(f(&run).encode_utf16());
    out
}

/// `String.prototype.toLowerCase` (Rust and Node 26 share Unicode 17, Final_Sigma included).
pub fn to_lower(text: &[u16]) -> Js {
    if text.iter().all(|&u| u < 0x80) {
        return text
            .iter()
            .map(|&u| u8::try_from(u).map_or(u, |b| u16::from(b.to_ascii_lowercase())))
            .collect();
    }
    map_runs(text, str::to_lowercase)
}

/// `String.prototype.normalize("NFC")`.
pub fn nfc(text: &[u16]) -> Js {
    if text.iter().all(|&u| u < 0x300) {
        return text.to_vec();
    }
    let normalizer = icu_normalizer::ComposingNormalizerBorrowed::new_nfc();
    map_runs(text, |run| normalizer.normalize(run).into_owned())
}

/// `String.prototype.trim`.
pub fn trim(text: &[u16]) -> &[u16] {
    let is_space = |u: &u16| space(u32::from(*u));
    let start = text.iter().position(|u| !is_space(u)).unwrap_or(text.len());
    let end = text
        .iter()
        .rposition(|u| !is_space(u))
        .map_or(start, |i| i + 1);
    &text[start..end.max(start)]
}

/// `text.split(/\s+/).filter((token) => token.length > 0)`.
pub fn split_whitespace(text: &[u16]) -> Vec<Js> {
    text.split(|&u| space(u32::from(u)))
        .filter(|token| !token.is_empty())
        .map(<[u16]>::to_vec)
        .collect()
}

/// `text.indexOf(needle, from)`.
pub fn index_of(text: &[u16], needle: &[u16], from: usize) -> Option<usize> {
    if needle.is_empty() {
        return Some(from.min(text.len()));
    }
    if needle.len() > text.len() {
        return None;
    }
    (from..=text.len() - needle.len()).find(|&i| text[i..].starts_with(needle))
}

pub fn includes(text: &[u16], needle: &[u16]) -> bool {
    index_of(text, needle, 0).is_some()
}

/// Replaces every `from` unit with `to`.
pub fn replace_unit(text: &[u16], from: &[u16], to: u16) -> Js {
    text.iter()
        .map(|u| if from.contains(u) { to } else { *u })
        .collect()
}

/// `foldInPlace`: case and accents folded one unit at a time, the same length as `text`.
pub fn fold_in_place(text: &[u16]) -> Js {
    let folded: Js = text
        .iter()
        .map(|&u| {
            if u < 0x80 {
                return u;
            }
            tables::FOLD
                .binary_search_by_key(&u, |&(from, _)| from)
                .map_or(u, |i| tables::FOLD[i].1)
        })
        .collect();
    to_lower(&folded)
}

/// `stripCombiningAccents`.
pub fn strip_combining_accents(word: &[u16]) -> Js {
    word.iter()
        .copied()
        .filter(|&u| !(0x300..=0x36f).contains(&u))
        .collect()
}

/// `foldWords`.
pub fn fold_words(text: &[u16]) -> Js {
    join(&split_whitespace(&fold_in_place(&nfc(text))), b' ')
}

pub fn join(parts: &[Js], separator: u8) -> Js {
    let mut out = Js::new();
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            out.push(u16::from(separator));
        }
        out.extend_from_slice(part);
    }
    out
}

/// `Math.max(a, b)`: NaN wins, and +0 over -0.
pub fn js_max(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else if a == b {
        if a.is_sign_positive() { a } else { b }
    } else if a > b {
        a
    } else {
        b
    }
}

/// `Math.min(a, b)`: NaN wins, and -0 over +0.
pub fn js_min(a: f64, b: f64) -> f64 {
    if a.is_nan() || b.is_nan() {
        f64::NAN
    } else if a == b {
        if a.is_sign_negative() { a } else { b }
    } else if a < b {
        a
    } else {
        b
    }
}

/// `String.prototype.localeCompare` with Node's default collator.
pub fn locale_compare(left: &[u16], right: &[u16]) -> f64 {
    use icu_collator::options::CollatorOptions;
    use icu_collator::{Collator, CollatorBorrowed};
    use std::sync::LazyLock;
    static COLLATOR: LazyLock<Option<CollatorBorrowed<'static>>> = LazyLock::new(|| {
        Collator::try_new(
            icu_locale::locale!("en-US").into(),
            CollatorOptions::default(),
        )
        .ok()
    });
    let Some(collator) = COLLATOR.as_ref() else {
        return 0.0;
    };
    match collator.compare_utf16(left, right) {
        std::cmp::Ordering::Less => -1.0,
        std::cmp::Ordering::Equal => 0.0,
        std::cmp::Ordering::Greater => 1.0,
    }
}

/// JS `Array.prototype.sort(compare)`, as V8 runs it (copied from the bridge's `js.rs`).
///
/// With a consistent comparator any stable sort agrees with JS. With one that returns NaN or
/// contradicts itself, the order depends on the algorithm: under 64 elements this reproduces
/// V8's TimSort exactly (one run, then binary insertion); longer arrays use Rust's stable sort.
pub fn sort<T>(items: &mut [T], mut compare: impl FnMut(&T, &T) -> f64) {
    let n = items.len();
    if n < 2 {
        return;
    }
    if n >= 64 {
        items.sort_by(|a, b| {
            compare(a, b)
                .partial_cmp(&0.0)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        return;
    }
    // CountAndMakeRun: the leading ascending run, or strictly descending run (reversed).
    let mut run = 2;
    let descending = compare(&items[1], &items[0]) < 0.0;
    while run < n {
        let order = compare(&items[run], &items[run - 1]);
        if (descending && order >= 0.0) || (!descending && order < 0.0) {
            break;
        }
        run += 1;
    }
    if descending {
        items[..run].reverse();
    }
    // BinaryInsertionSort of the rest.
    for start in run..n {
        let (mut left, mut right) = (0, start);
        while left < right {
            let mid = left + ((right - left) >> 1);
            if compare(&items[start], &items[mid]) < 0.0 {
                right = mid;
            } else {
                left = mid + 1;
            }
        }
        items[left..=start].rotate_right(1);
    }
}
