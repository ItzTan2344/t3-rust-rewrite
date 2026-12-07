//! The Rust port of `packages/shared/src/cliArgs.ts`.

#![forbid(unsafe_code)]

use serde_json::{Map, Value};

use crate::js;

/// JS `\s`.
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

fn tokenize(input: &str) -> Vec<String> {
    // Every character the tokenizer acts on is in the BMP, so walking chars matches the
    // original's walk over UTF-16 units.
    let chars: Vec<char> = input.chars().collect();
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut quoted = false;
    let mut index = 0;
    while index < chars.len() {
        let c = chars[index];
        if let Some(q) = quote {
            if c == q {
                quote = None;
                quoted = true;
            } else if c == '\\' && q == '"' {
                match chars.get(index + 1) {
                    Some(&next) if matches!(next, '"' | '\\' | '$' | '`') => {
                        current.push(next);
                        index += 1;
                    }
                    _ => current.push(c),
                }
            } else {
                current.push(c);
            }
            index += 1;
            continue;
        }
        if c == '\'' || c == '"' {
            quote = Some(c);
            quoted = true;
        } else if matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{c}' | '\u{b}') {
            if !current.is_empty() || quoted {
                tokens.push(std::mem::take(&mut current));
                quoted = false;
            }
        } else if c == '\\' {
            match chars.get(index + 1) {
                Some(&next) if is_js_space(next) || next == '\'' || next == '"' => {
                    current.push(next);
                    index += 1;
                }
                _ => current.push(c),
            }
        } else {
            current.push(c);
        }
        index += 1;
    }
    if !current.is_empty() || quoted {
        tokens.push(current);
    }
    tokens
}

/// Port of `tokenizeCliArgs` (`packages/shared/src/cliArgs.ts:12`).
pub fn tokenize_cli_args(args: Option<String>) -> Result<Vec<String>, String> {
    Ok(args.as_deref().map(tokenize).unwrap_or_default())
}

/// `new Set(value)` membership for strings: `None` when the option is absent or falsy.
fn string_set(value: Option<&Value>) -> Result<Option<Vec<String>>, String> {
    let Some(value) = value else { return Ok(None) };
    match value {
        Value::Null | Value::Bool(false) => Ok(None),
        Value::String(s) if s.is_empty() => Ok(None),
        Value::Number(n) if n.as_f64() == Some(0.0) => Ok(None),
        Value::Array(items) => Ok(Some(
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
        )),
        Value::String(s) => Ok(Some(s.chars().map(String::from).collect())),
        v if js::is_undefined(v) => Ok(None),
        v if js::as_number(v).is_some_and(|n| n.is_nan() || n == 0.0) => Ok(None),
        _ => Err("TypeError: object is not iterable".into()),
    }
}

/// A canonical array index ("0", "17"; not "01" or "4294967295"): JS lists these keys first.
fn array_index(key: &str) -> Option<u32> {
    let n: u32 = key.parse().ok()?;
    (n < u32::MAX && n.to_string() == key).then_some(n)
}

/// A plain JS object's own keys in JS order: array indices ascending, then insertion order.
struct Flags(Vec<(String, Value)>);

impl Flags {
    fn set(&mut self, key: &str, value: Value) {
        // `flags.__proto__ = x` sets the prototype (or does nothing); it never adds a key.
        if key == "__proto__" {
            return;
        }
        match self.0.iter_mut().find(|(k, _)| k == key) {
            Some(slot) => slot.1 = value,
            None => self.0.push((key.to_string(), value)),
        }
    }

    fn into_value(self) -> Value {
        let (mut indices, rest): (Vec<_>, Vec<_>) = self
            .0
            .into_iter()
            .partition(|(k, _)| array_index(k).is_some());
        indices.sort_by_key(|(k, _)| array_index(k));
        Value::Object(indices.into_iter().chain(rest).collect::<Map<_, _>>())
    }
}

/// `Array.from(args)` for a non-string value.
fn array_from(args: &Value) -> Result<Vec<Value>, String> {
    match args {
        Value::Array(items) => Ok(items.clone()),
        Value::Null => Err("TypeError: Cannot convert undefined or null to object".into()),
        v if js::is_undefined(v) => {
            Err("TypeError: Cannot convert undefined or null to object".into())
        }
        Value::Object(o) => {
            // An array-like: `length` items read by index (missing ones are undefined).
            let len = o.get("length").and_then(js::as_number).unwrap_or(0.0);
            let len = if len.is_finite() && len > 0.0 {
                len.floor() as usize
            } else {
                0
            };
            Ok((0..len)
                .map(|i| o.get(&i.to_string()).cloned().unwrap_or_else(js::undefined))
                .collect())
        }
        _ => Ok(Vec::new()),
    }
}

/// Port of `parseCliArgs` (`packages/shared/src/cliArgs.ts:73`).
pub fn parse_cli_args(
    args: serde_json::Value,
    options: Option<serde_json::Value>,
) -> Result<serde_json::Value, String> {
    let tokens: Vec<Value> = match &args {
        Value::String(s) => tokenize(s).into_iter().map(Value::String).collect(),
        other => array_from(other)?,
    };
    let options = options.filter(|o| !o.is_null() && !js::is_undefined(o));
    let option = |key: &str| {
        options
            .as_ref()
            .and_then(|o| o.get(key))
            .filter(|v| !js::is_undefined(v))
    };
    let boolean_set = string_set(option("booleanFlags"))?;
    let value_set = string_set(option("valueFlags"))?;
    let has = |set: &Option<Vec<String>>, key: &str| {
        set.as_ref().is_some_and(|s| s.iter().any(|x| x == key))
    };

    let mut flags = Flags(Vec::new());
    let mut positionals: Vec<Value> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let token = match &tokens[i] {
            Value::String(s) => s.as_str(),
            _ => return Err("TypeError: token.startsWith is not a function".into()),
        };
        if token == "--" {
            positionals.extend(tokens[i + 1..].iter().cloned());
            break;
        }
        if let Some(rest) = token.strip_prefix("--") {
            if let Some((key, value)) = rest.split_once('=') {
                flags.set(key, Value::String(value.into()));
                i += 1;
                continue;
            }
            if has(&boolean_set, rest) {
                flags.set(rest, Value::Null);
                i += 1;
                continue;
            }
            let next = tokens.get(i + 1).filter(|n| !js::is_undefined(n));
            let takes_next = match next {
                None => false,
                Some(_) if has(&value_set, rest) => true,
                Some(Value::String(n)) => !n.starts_with("--"),
                Some(_) => return Err("TypeError: next.startsWith is not a function".into()),
            };
            if let (true, Some(next)) = (takes_next, next) {
                flags.set(rest, next.clone());
                i += 2;
            } else {
                flags.set(rest, Value::Null);
                i += 1;
            }
        } else {
            positionals.push(Value::String(token.into()));
            i += 1;
        }
    }
    let mut out = Map::new();
    out.insert("flags".into(), flags.into_value());
    out.insert("positionals".into(), Value::Array(positionals));
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn index_keys_come_first() {
        let out = parse_cli_args(json!(["--x", "a", "--10", "b", "--2", "c"]), None);
        let keys: Vec<String> = out.unwrap()["flags"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(keys, ["2", "10", "x"]);
    }

    #[test]
    fn quotes_and_escapes() {
        assert_eq!(tokenize(r#"'a b' "c \" d" e\ f"#), ["a b", "c \" d", "e f"]);
        assert_eq!(tokenize("''"), [""]);
    }
}
