//! The Rust port of `packages/shared/src/changedFileKind.ts`.

#![forbid(unsafe_code)]

use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value, json};

const GENERATED_FILES: [&str; 20] = [
    "bun.lock",
    "bun.lockb",
    "cargo.lock",
    "composer.lock",
    "deno.lock",
    "flake.lock",
    "gemfile.lock",
    "go.sum",
    "gradle.lockfile",
    "mix.lock",
    "npm-shrinkwrap.json",
    "package-lock.json",
    "packages.lock.json",
    "pipfile.lock",
    "pnpm-lock.yaml",
    "podfile.lock",
    "poetry.lock",
    "pubspec.lock",
    "uv.lock",
    "yarn.lock",
];
const GENERATED_DIRS: [&str; 3] = ["__generated__", "_generated", "generated"];
const MOCK_DIRS: [&str; 10] = [
    "__fixtures__",
    "__mocks__",
    "__snapshots__",
    "fakes",
    "fixture",
    "fixtures",
    "mock",
    "mocks",
    "stubs",
    "testdata",
];
const TEST_DIRS: [&str; 9] = [
    "__tests__",
    "__test__",
    "cypress",
    "e2e",
    "evals",
    "spec",
    "specs",
    "test",
    "tests",
];

fn re(pattern: &str) -> Regex {
    Regex::new(pattern).expect("valid regex")
}

// The original's `/i` patterns fold ASCII letters only (non-unicode JS regex), so these match
// lowercase patterns against `to_ascii_lowercase()`. JS `.` stops at line terminators: `[^\n\r  ]`.
static GENERATED_NAME: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"(\.generated\.|\.gen\.|\.g\.dart$|\.pb\.go$|_pb2(_grpc)?\.py$|\.pb\.(cc|h)$|\.min\.(js|css)$|\.([cm]?js|jsx|d\.[cm]?ts|css)\.map$)",
    )
});
static MOCK_NAME: LazyLock<Regex> =
    LazyLock::new(|| re(r"(\.snap$|\.(mocks?|fixtures?|stubs?|fakes?)\.[^.]+$)"));
// Case-sensitive after the prefix: `MockClock.ts` is a mock, `Mockup.ts` is not.
static MOCK_PREFIX: LazyLock<Regex> =
    LazyLock::new(|| re(r"^([Mm]ocks?|[Ff]ixtures?|[Ss]tubs?|[Ff]akes?)([-_.A-Z]|$)"));
static TEST_NAME: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"(\.(test|spec|e2e|eval|stories)\.[^.]+$|\.(test|spec)-d\.[cm]?[jt]sx?$|\.cy\.[cm]?[jt]sx?$|_(tests?|spec)\.[^.]+$|^test_[^\n\r\x{2028}\x{2029}]+\.py$|^conftest\.py$|^(vitest|jest)\.setup\.[^.]+$)",
    )
});
// Case-sensitive: `FooTest.java` is a test class, `Latest.java` is not.
static CLASS_TEST_NAME: LazyLock<Regex> =
    LazyLock::new(|| re(r"(Tests?|Spec)\.(java|kt|kts|scala|groovy|cs|php|swift|m)$"));
static DOCS_NAME: LazyLock<Regex> = LazyLock::new(|| re(r"\.(md|mdx|markdown|rst|adoc|txt)$"));
// Plain-text files that tools read as config or input, not prose.
static NOT_DOCS_NAME: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"^(requirements[^\n\r\x{2028}\x{2029}]*|constraints[^\n\r\x{2028}\x{2029}]*|cmakelists|robots|llms)\.txt$",
    )
});

fn classify(path: &str) -> &'static str {
    // Paths come from Git, where `/` is the only separator and `\` is a legal filename character.
    let mut segments: Vec<&str> = path.split('/').collect();
    let name = segments.pop().unwrap_or("");
    let dirs: Vec<String> = segments.iter().map(|s| s.to_lowercase()).collect();
    let in_dir = |set: &[&str]| dirs.iter().any(|d| set.contains(&d.as_str()));
    let folded = name.to_ascii_lowercase();
    if GENERATED_FILES.contains(&name.to_lowercase().as_str())
        || GENERATED_NAME.is_match(&folded)
        || in_dir(&GENERATED_DIRS)
    {
        return "generated";
    }
    if MOCK_NAME.is_match(&folded) || MOCK_PREFIX.is_match(name) || in_dir(&MOCK_DIRS) {
        return "mocks";
    }
    if TEST_NAME.is_match(&folded) || CLASS_TEST_NAME.is_match(name) || in_dir(&TEST_DIRS) {
        return "tests";
    }
    if DOCS_NAME.is_match(&folded) && !NOT_DOCS_NAME.is_match(&folded) {
        return "docs";
    }
    "code"
}

/// Port of `classifyChangedFile` (`packages/shared/src/changedFileKind.ts:97`).
pub fn classify_changed_file(path: String) -> Result<String, String> {
    Ok(classify(&path).to_string())
}

/// Port of `isTestChangedFile` (`packages/shared/src/changedFileKind.ts:91`).
pub fn is_test_changed_file(path: String) -> Result<bool, String> {
    Ok(matches!(classify(&path), "tests" | "mocks"))
}

fn is_undefined(v: &Value) -> bool {
    v.as_object().is_some_and(|o| o.contains_key("$undefined"))
}

fn num_marker(v: &Value) -> Option<f64> {
    match v.get("$num")?.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY), // recorded-literal: the bridge's marker for non-finite numbers
        "-Infinity" => Some(f64::NEG_INFINITY),
        "-0" => Some(-0.0),
        _ => None,
    }
}

fn utf16_string(v: &Value) -> Option<String> {
    let units: Vec<u16> = v
        .get("$utf16")?
        .as_array()?
        .iter()
        .map(|u| u.as_u64().and_then(|u| u16::try_from(u).ok()))
        .collect::<Option<_>>()?;
    Some(String::from_utf16_lossy(&units))
}

fn js_number_string(x: f64) -> String {
    if x == 0.0 {
        return "0".into();
    }
    ryu_js::Buffer::new().format(x).to_string()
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
            .map(|x| {
                if x.is_null() || is_undefined(x) {
                    String::new()
                } else {
                    js_string(x)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => {
            if is_undefined(v) {
                "undefined".into()
            } else if let Some(n) = num_marker(v) {
                js_number_string(n)
            } else if let Some(s) = utf16_string(v) {
                s
            } else {
                "[object Object]".into()
            }
        }
    }
}

/// A running `+=` total: a number until a string operand turns it into a string.
#[derive(Clone)]
enum Sum {
    Num(f64),
    Str(String),
}

impl Sum {
    /// JS `this += value`, after ToPrimitive: objects and arrays become strings.
    fn add(&mut self, value: &Value) {
        let operand: Result<f64, String> = match value {
            Value::Null => Ok(0.0),
            Value::Bool(b) => Ok(f64::from(u8::from(*b))),
            Value::Number(n) => Ok(n.as_f64().unwrap_or(f64::NAN)),
            Value::String(s) => Err(s.clone()),
            Value::Array(_) => Err(js_string(value)),
            Value::Object(_) => {
                if is_undefined(value) {
                    Ok(f64::NAN)
                } else if let Some(n) = num_marker(value) {
                    Ok(n)
                } else {
                    Err(js_string(value))
                }
            }
        };
        *self = match (&*self, operand) {
            (Sum::Num(a), Ok(b)) => Sum::Num(a + b),
            (Sum::Num(a), Err(b)) => Sum::Str(js_number_string(*a) + &b),
            (Sum::Str(a), Ok(b)) => Sum::Str(a.clone() + &js_number_string(b)),
            (Sum::Str(a), Err(b)) => Sum::Str(a.clone() + &b),
        };
    }

    fn to_value(&self) -> Value {
        match self {
            Sum::Str(s) => Value::String(s.clone()),
            Sum::Num(x) if x.is_nan() => json!({"$num": "NaN"}),
            Sum::Num(x) if x.is_infinite() => {
                json!({"$num": if *x > 0.0 { "Infinity" } else { "-Infinity" }})
            }
            Sum::Num(x) if x.fract() == 0.0 && x.abs() < (1u64 << 53) as f64 => json!(*x as i64),
            Sum::Num(x) => serde_json::Number::from_f64(*x).map_or(Value::Null, Value::Number),
        }
    }
}

fn prop(value: &Value, key: &str) -> Value {
    match value {
        Value::Object(o) if !is_undefined(value) => o
            .get(key)
            .cloned()
            .unwrap_or_else(|| json!({"$undefined": true})),
        _ => json!({"$undefined": true}),
    }
}

/// Port of `summarizeChangedFiles` (`packages/shared/src/changedFileKind.ts:5`).
pub fn summarize_changed_files(files: serde_json::Value) -> Result<serde_json::Value, String> {
    const KINDS: [&str; 5] = ["code", "tests", "mocks", "generated", "docs"];
    let items: Vec<Value> = match &files {
        Value::Array(items) => items.clone(),
        Value::String(s) => s.chars().map(|c| Value::String(c.into())).collect(),
        _ => return Err("TypeError: files is not iterable".into()),
    };
    let mut buckets = [(); 5].map(|()| (Sum::Num(0.0), Sum::Num(0.0)));
    for file in &items {
        if file.is_null() || is_undefined(file) {
            return Err("TypeError: Cannot read properties of null (reading 'path')".into());
        }
        let path = match prop(file, "path") {
            Value::String(s) => s,
            p => utf16_string(&p).ok_or("TypeError: path.split is not a function")?,
        };
        let kind = classify(&path);
        let bucket = &mut buckets[KINDS.iter().position(|k| *k == kind).unwrap_or(0)];
        bucket.0.add(&prop(file, "additions"));
        bucket.1.add(&prop(file, "deletions"));
    }
    let mut out = Map::new();
    for (kind, (additions, deletions)) in KINDS.iter().zip(buckets.iter()) {
        out.insert(
            (*kind).into(),
            json!({"additions": additions.to_value(), "deletions": deletions.to_value()}),
        );
    }
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn case_folding_is_ascii_only() {
        assert_eq!(classify("A.MD"), "docs");
        assert_eq!(classify("\u{212a}.md"), "docs");
        assert_eq!(classify("a.te\u{17f}t.ts"), "code");
    }

    #[test]
    fn string_additions_concatenate() {
        let mut s = Sum::Num(1.0);
        s.add(&json!("3"));
        s.add(&json!(2));
        assert_eq!(s.to_value(), json!("132"));
    }
}
