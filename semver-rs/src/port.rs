//! The Rust port of `packages/shared/src/semver.ts`.

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::sync::LazyLock;

use icu_collator::options::CollatorOptions;
use icu_collator::{Collator, CollatorBorrowed};
use icu_locale::locale;
use regex::Regex;
use serde_json::{Map, Value, json};

/// JS `\s` and `String.prototype.trim` whitespace (differs from `char::is_whitespace`: U+FEFF in, U+0085 out).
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

fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_space)
}

/// JS `/^\d+$/`: ASCII digits only.
fn is_number_segment(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// `Number(digits)` / `Number.parseInt(digits, 10)` for an ASCII digit string: rounds like JS, overflows to Infinity.
fn digits_to_f64(s: &str) -> f64 {
    s.parse::<f64>().unwrap_or(f64::NAN)
}

fn trimmed_nonempty(s: &str, sep: char) -> Vec<&str> {
    s.split(sep)
        .map(js_trim)
        .filter(|x| !x.is_empty())
        .collect()
}

fn normalize_semver_version(version: &str) -> String {
    let without_build = js_trim(version).split('+').next().unwrap_or("");
    let (main, prerelease) = without_build.split_once('-').unwrap_or((without_build, ""));
    let mut segments: Vec<&str> = trimmed_nonempty(main, '.');
    while !segments.is_empty() && segments.len() < 3 {
        segments.push("0");
    }
    if prerelease.is_empty() {
        segments.join(".")
    } else {
        format!("{}-{}", segments.join("."), prerelease)
    }
}

struct Parsed<'a> {
    major: f64,
    minor: f64,
    patch: f64,
    prerelease: Vec<&'a str>,
}

fn parse(normalized: &str) -> Option<Parsed<'_>> {
    let normalized = normalized.strip_prefix('v').unwrap_or(normalized);
    let (main, prerelease) = normalized.split_once('-').unwrap_or((normalized, ""));
    let segments: Vec<&str> = main.split('.').collect();
    let [major, minor, patch] = segments[..] else {
        return None;
    };
    if ![major, minor, patch].into_iter().all(is_number_segment) {
        return None;
    }
    let [major, minor, patch] = [major, minor, patch].map(digits_to_f64);
    // `Number.isInteger` is false only for an overflow to Infinity.
    if ![major, minor, patch].iter().all(|x| x.is_finite()) {
        return None;
    }
    Some(Parsed {
        major,
        minor,
        patch,
        prerelease: trimmed_nonempty(prerelease, '.'),
    })
}

fn number(x: f64) -> Value {
    if x.fract() == 0.0 && x.abs() < (1u64 << 53) as f64 {
        json!(x as i64)
    } else {
        serde_json::Number::from_f64(x).map_or(Value::Null, Value::Number)
    }
}

/// Port of `parseSemver` (`packages/shared/src/semver.ts:29`).
pub fn parse_semver(value: String) -> Result<Option<serde_json::Value>, String> {
    let normalized = normalize_semver_version(&value);
    Ok(parse(&normalized).map(|p| {
        let mut o = Map::new();
        o.insert("major".into(), number(p.major));
        o.insert("minor".into(), number(p.minor));
        o.insert("patch".into(), number(p.patch));
        o.insert("prerelease".into(), json!(p.prerelease));
        Value::Object(o)
    }))
}

/// `BigInt(a) < BigInt(b)` for ASCII digit strings.
fn compare_digits(a: &str, b: &str) -> Ordering {
    let a = a.trim_start_matches('0');
    let b = b.trim_start_matches('0');
    a.len().cmp(&b.len()).then_with(|| a.cmp(b))
}

fn compare_prerelease_identifier(left: &str, right: &str) -> Ordering {
    match (is_number_segment(left), is_number_segment(right)) {
        (true, true) => compare_digits(left, right),
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        // JS `<` on strings compares UTF-16 code units.
        (false, false) => left.encode_utf16().cmp(right.encode_utf16()),
    }
}

static COLLATOR: LazyLock<CollatorBorrowed<'static>> = LazyLock::new(|| {
    // Node's default `localeCompare`: en-US, tertiary strength.
    Collator::try_new(locale!("en-US").into(), CollatorOptions::default())
        .expect("compiled collation data includes en-US")
});

fn ordering_value(o: Ordering) -> f64 {
    match o {
        Ordering::Less => -1.0,
        Ordering::Equal => 0.0,
        Ordering::Greater => 1.0,
    }
}

/// Port of `compareSemverVersions` (`packages/shared/src/semver.ts:97`).
pub fn compare_semver_versions(left: String, right: String) -> Result<f64, String> {
    let (nl, nr) = (
        normalize_semver_version(&left),
        normalize_semver_version(&right),
    );
    let (Some(l), Some(r)) = (parse(&nl), parse(&nr)) else {
        return Ok(ordering_value(COLLATOR.compare(&left, &right)));
    };
    if l.major != r.major {
        return Ok(l.major - r.major);
    }
    if l.minor != r.minor {
        return Ok(l.minor - r.minor);
    }
    if l.patch != r.patch {
        return Ok(l.patch - r.patch);
    }
    match (l.prerelease.is_empty(), r.prerelease.is_empty()) {
        (true, true) => return Ok(0.0),
        (true, false) => return Ok(1.0),
        (false, true) => return Ok(-1.0),
        (false, false) => {}
    }
    for i in 0..l.prerelease.len().max(r.prerelease.len()) {
        let (Some(a), Some(b)) = (l.prerelease.get(i), r.prerelease.get(i)) else {
            return Ok(if i >= l.prerelease.len() { -1.0 } else { 1.0 });
        };
        let c = compare_prerelease_identifier(a, b);
        if c != Ordering::Equal {
            return Ok(ordering_value(c));
        }
    }
    Ok(0.0)
}

fn js_number_string(x: f64) -> String {
    if x == 0.0 {
        return "0".into(); // String(-0) is "0"
    }
    ryu_js::Buffer::new().format(x).to_string()
}

fn utf16_lossy(v: &Value) -> Option<String> {
    let units: Vec<u16> = v
        .as_array()?
        .iter()
        .map(|u| u.as_u64().and_then(|u| u16::try_from(u).ok()))
        .collect::<Option<_>>()?;
    Some(String::from_utf16_lossy(&units))
}

/// A JS string argument as the bridge delivers it: plain, or `{"$utf16": [...]}` with lone surrogates.
fn as_js_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Object(o) => o.get("$utf16").and_then(utf16_lossy),
        _ => None,
    }
}

/// JS `String(value)` for a value the bridge delivers.
fn js_string(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => js_number_string(n.as_f64().unwrap_or(f64::NAN)),
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|x| match x {
                Value::Null => String::new(),
                Value::Object(o) if o.contains_key("$undefined") => String::new(),
                x => js_string(x),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(o) => {
            if o.contains_key("$undefined") {
                "undefined".into()
            } else if let Some(n) = o.get("$num").and_then(Value::as_str) {
                if n == "-0" { "0".into() } else { n.into() }
            } else if let Some(s) = o.get("$utf16").and_then(utf16_lossy) {
                s
            } else {
                "[object Object]".into()
            }
        }
    }
}

static VERSION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([0-9]+)(?:\.([0-9]+))?(?:\.([0-9]+))?(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$")
        .expect("valid regex")
});
static TARGET_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([0-9]+)(?:\.([0-9]+))?(?:\.([0-9]+))?$").expect("valid regex"));

const OPERATORS: [&str; 6] = [">=", "<=", "^", ">", "<", "="];

/// `s.replace(/(\^|>=|>|<=|<|=)\s+(?=v?\d)/g, "$1")`: drops spaces between an operator and a version.
fn join_operators(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if let Some(op) = OPERATORS.iter().find(|op| rest.starts_with(**op)) {
            let after = &rest[op.len()..];
            let spaces = after.len() - after.trim_start_matches(is_js_space).len();
            let next = &after[spaces..];
            let next = next.strip_prefix('v').unwrap_or(next);
            if spaces > 0 && next.starts_with(|c: char| c.is_ascii_digit()) {
                out.push_str(op);
                rest = &after[spaces..];
                continue;
            }
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

fn satisfies_comparator(version: [f64; 3], comparator: &str) -> bool {
    let comparator = js_trim(comparator);
    let op = OPERATORS
        .iter()
        .find(|op| comparator.starts_with(**op))
        .copied();
    let rest = &comparator[op.map_or(0, str::len)..];
    let rest = js_trim_start(rest);
    let target_text = rest.strip_prefix('v').unwrap_or(rest);
    let Some(t) = TARGET_RE.captures(target_text) else {
        return false;
    };
    let has_minor = t.get(2).is_some();
    let has_patch = t.get(3).is_some();
    let part = |i: usize| t.get(i).map_or(0.0, |m| digits_to_f64(m.as_str()));
    let target = [part(1), part(2), part(3)];
    let compared = version
        .iter()
        .zip(target.iter())
        .find(|(v, t)| v != t)
        .map_or(0, |(v, t)| if v > t { 1 } else { -1 });
    match op.unwrap_or("=") {
        "^" => {
            if compared < 0 {
                false
            } else if target[0] > 0.0 || !has_minor {
                version[0] == target[0]
            } else if target[1] > 0.0 || !has_patch {
                version[0] == 0.0 && version[1] == target[1]
            } else {
                version[0] == 0.0 && version[1] == 0.0 && version[2] == target[2]
            }
        }
        ">=" => compared >= 0,
        ">" => compared > 0,
        "<=" => compared <= 0,
        "<" => compared < 0,
        _ => compared == 0,
    }
}

fn js_trim_start(s: &str) -> &str {
    s.trim_start_matches(is_js_space)
}

/// Port of `satisfiesSemverRange` (`packages/shared/src/semver.ts:145`).
pub fn satisfies_semver_range(
    raw_version: serde_json::Value,
    range: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let raw = js_string(&raw_version);
    let normalized = js_trim(&raw);
    let normalized = normalized.strip_prefix('v').unwrap_or(normalized);
    let Some(m) = VERSION_RE.captures(normalized) else {
        return Ok(Value::Bool(false));
    };
    let part = |i: usize| m.get(i).map_or(0.0, |m| digits_to_f64(m.as_str()));
    let version = [part(1), part(2), part(3)];
    let Some(range) = as_js_string(&range) else {
        return Err("TypeError: range.split is not a function".into());
    };
    let any = range.split("||").any(|group| {
        let joined = join_operators(js_trim(group));
        let comparators: Vec<&str> = joined
            .split(is_js_space)
            .filter(|c| !c.is_empty())
            .collect();
        !comparators.is_empty() && comparators.iter().all(|c| satisfies_comparator(version, c))
    });
    Ok(Value::Bool(any))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spaces_join_only_before_a_version() {
        assert_eq!(join_operators(">= 1.2 <  v2 = x"), ">=1.2 <v2 = x");
    }

    #[test]
    fn prerelease_numbers_compare_as_bigints() {
        assert_eq!(compare_digits("0010", "9"), Ordering::Greater);
        assert_eq!(
            compare_semver_versions("1.0.0-2".into(), "1.0.0-10".into()),
            Ok(-1.0)
        );
    }
}
