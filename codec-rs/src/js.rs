//! Values carried by the rust-anything bridge.

use serde_json::{Value, json};

/// JS `\s` and `String.prototype.trim` whitespace (differs from `char::is_whitespace`: U+FEFF in, U+0085 out).
pub fn is_js_space(c: char) -> bool {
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

pub fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_space)
}

pub fn undefined() -> Value {
    json!({"$undefined": true})
}

/// Read the value of an exact, single-property marker.
pub fn marker<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value.as_object().filter(|obj| obj.len() == 1)?.get(key)
}

pub fn is_undefined_marker(value: &Value) -> bool {
    marker(value, "$undefined") == Some(&Value::Bool(true))
}

pub fn as_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| parse_num_marker(marker(value, "$num")?))
}

pub fn string_units(value: &Value) -> Option<Vec<u16>> {
    match value {
        Value::String(text) => Some(text.encode_utf16().collect()),
        _ => decode_units(marker(value, "$utf16")?),
    }
}

pub fn as_js_string(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        _ => utf16_string(value),
    }
}

/// Encode UTF-16 without losing unpaired surrogates at the bridge.
pub fn encode_utf16(units: &[u16]) -> Value {
    match String::from_utf16(units) {
        Ok(text) => Value::String(text),
        Err(_) => json!({"$utf16": units}),
    }
}

pub fn float_value(x: f64) -> Value {
    if x.is_nan() {
        json!({"$num": "NaN"})
    } else if x.is_infinite() {
        json!({"$num": if x > 0.0 { "Infinity" } else { "-Infinity" }})
    } else if x == 0.0 && x.is_sign_negative() {
        json!({"$num": "-0"})
    } else {
        json!(x)
    }
}

/// Encode a JS number, keeping safe integers in integer form.
pub fn number(value: f64) -> Value {
    if value.fract() == 0.0
        && value.abs() < 9_007_199_254_740_992.0
        && (value != 0.0 || !value.is_sign_negative())
    {
        Value::from(value as i64)
    } else {
        float_value(value)
    }
}

pub fn value_float(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| num_marker(value))
}

pub fn is_undefined(v: &Value) -> bool {
    v.as_object().is_some_and(|o| o.contains_key("$undefined"))
}

pub fn num_marker(v: &Value) -> Option<f64> {
    parse_num_marker(v.get("$num")?)
}

fn parse_num_marker(value: &Value) -> Option<f64> {
    match value.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        "-0" => Some(-0.0),
        _ => None,
    }
}

pub fn utf16_units(v: &Value) -> Option<Vec<u16>> {
    decode_units(v.get("$utf16")?)
}

fn decode_units(value: &Value) -> Option<Vec<u16>> {
    value
        .as_array()?
        .iter()
        .map(|u| u.as_u64().and_then(|u| u16::try_from(u).ok()))
        .collect()
}

/// Convert a marked string to Rust text, replacing unpaired surrogates.
pub fn utf16_string(v: &Value) -> Option<String> {
    utf16_units(v).map(|units| String::from_utf16_lossy(&units))
}

pub fn js_number_string(x: f64) -> String {
    ryu_js::Buffer::new().format(x).to_string()
}

/// JS `String(value)` for a value the bridge delivers.
pub fn js_string(v: &Value) -> String {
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
pub enum Sum {
    Num(f64),
    Str(String),
}

impl Sum {
    /// JS `this += value`, after ToPrimitive: objects and arrays become strings.
    pub fn add(&mut self, value: &Value) {
        match self {
            Sum::Str(text) => text.push_str(&js_string(value)),
            Sum::Num(total) => {
                let number = match value {
                    Value::Null => Some(0.0),
                    Value::Bool(b) => Some(f64::from(u8::from(*b))),
                    Value::Number(n) => n.as_f64(),
                    _ if is_undefined(value) => Some(f64::NAN),
                    _ => num_marker(value),
                };
                if let Some(number) = number {
                    *total += number;
                } else {
                    *self = Sum::Str(js_number_string(*total) + &js_string(value));
                }
            }
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            Sum::Str(s) => Value::String(s.clone()),
            Sum::Num(x) => number(*x),
        }
    }
}
