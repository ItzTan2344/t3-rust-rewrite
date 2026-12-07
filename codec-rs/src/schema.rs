//! Serde adapters for the Effect Schema rules used by T3 contracts.
//!
//! Structs use serde's default unknown-key stripping and field defaults. Use
//! serde's tagged enums for tagged errors and plain strings for IsoDateTime.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de, ser};
use serde_json::Value;

use crate::js::{is_js_space, js_trim};

/// Use with #[serde(default, deserialize_with = "...", skip_serializing_if = "Option::is_none")].
pub fn optional<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    required_nullable(deserializer)?.map_or_else(
        || Err(de::Error::custom("Expected a non-null value, got null")),
        |value| Ok(Some(value)),
    )
}

/// Use with deserialize_with and no default so the key is required.
pub fn required_nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

/// Use with default and skip_serializing_if = "Option::is_none" on Option<Option<T>>.
pub fn optional_nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    required_nullable(deserializer).map(Some)
}

/// Use default for missing keys, and skip_serializing_if for optional or OmittedWhenNull fields.
pub fn forward_compatible<'de, D: Deserializer<'de>, T: de::DeserializeOwned>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Ok(T::deserialize(Value::deserialize(deserializer)?).ok())
}

pub mod forward_array {
    use super::*;

    pub fn deserialize<'de, D: Deserializer<'de>, T: de::DeserializeOwned>(
        deserializer: D,
    ) -> Result<Vec<T>, D::Error> {
        Ok(Vec::<Value>::deserialize(deserializer)?
            .into_iter()
            .filter_map(|value| T::deserialize(value).ok())
            .collect())
    }

    pub fn serialize<S: Serializer, T: Serialize>(
        items: &[T],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            items
                .iter()
                .filter_map(|item| serde_json::to_value(item).ok()),
        )
    }
}

/// An unknown tag survives decoding but fails serialization.
#[derive(Debug, PartialEq)]
pub enum ForwardUnion<T> {
    Known(T),
    Unknown { tag: String, value: String },
}

impl<T: de::DeserializeOwned> ForwardUnion<T> {
    pub fn decode(input: Value, tag: &str, known: &[&str]) -> Result<Self, serde_json::Error> {
        let value = input
            .get(tag)
            .and_then(Value::as_str)
            .ok_or_else(|| de::Error::custom(format_args!("Expected string at [{tag:?}]")))?;
        if known.contains(&value) {
            T::deserialize(input).map(Self::Known)
        } else {
            Ok(Self::Unknown {
                tag: tag.into(),
                value: value.into(),
            })
        }
    }
}

impl<T: Serialize> Serialize for ForwardUnion<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Known(value) => value.serialize(serializer),
            Self::Unknown { tag, .. } => Err(ser::Error::custom(format_args!(
                "Unknown {tag} values are never sent."
            ))),
        }
    }
}

pub mod number {
    use super::*;

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        let value = Value::deserialize(deserializer)?;
        match value.as_str() {
            Some("NaN") => Ok(f64::NAN),
            Some("Infinity") => Ok(f64::INFINITY),
            Some("-Infinity") => Ok(f64::NEG_INFINITY),
            _ => value
                .as_f64()
                .ok_or_else(|| de::Error::custom("Expected number")),
        }
    }

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if *value == 0.0 {
            serializer.serialize_i64(0)
        } else if value.is_finite() {
            serializer.serialize_f64(*value)
        } else {
            serializer.serialize_str(ryu_js::Buffer::new().format(*value))
        }
    }
}

pub mod finite {
    use super::*;

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        let value = f64::deserialize(deserializer)?;
        if value.is_finite() {
            Ok(value)
        } else {
            Err(de::Error::custom("Expected a finite number"))
        }
    }

    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if value.is_finite() {
            serializer.serialize_f64(*value)
        } else {
            Err(ser::Error::custom("Expected a finite number"))
        }
    }
}

pub mod int {
    use super::*;

    const MAX: i64 = (1 << 53) - 1;

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        let value = f64::deserialize(deserializer)?;
        if value.fract() == 0.0 && value.abs() <= MAX as f64 {
            Ok(value as i64)
        } else {
            Err(de::Error::custom("Expected a safe integer"))
        }
    }

    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        if (-MAX..=MAX).contains(value) {
            serializer.serialize_i64(*value)
        } else {
            Err(ser::Error::custom("Expected a safe integer"))
        }
    }
}

fn non_blank(value: &str) -> Result<&str, &'static str> {
    if value.is_empty() {
        Err("Expected a non-blank string")
    } else {
        Ok(value)
    }
}

macro_rules! text_codec {
    ($name:ident, $transform:expr) => {
        pub mod $name {
            use super::*;

            pub fn deserialize<'de, D: Deserializer<'de>>(
                deserializer: D,
            ) -> Result<String, D::Error> {
                let input = String::deserialize(deserializer)?;
                transform(&input)
                    .map(str::to_owned)
                    .map_err(de::Error::custom)
            }

            pub fn serialize<S: Serializer>(input: &str, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(transform(input).map_err(ser::Error::custom)?)
            }

            fn transform(input: &str) -> Result<&str, &'static str> {
                ($transform)(input)
            }
        }
    };
}

text_codec!(trimmed, |s| Ok(js_trim(s)));
text_codec!(trimmed_non_blank, |s| non_blank(js_trim(s)));
text_codec!(non_blank_string, check_non_blank);
text_codec!(git_ref_name, trim_git_ref);
text_codec!(cli_args_string, trim_cli_args);

fn check_non_blank(input: &str) -> Result<&str, &'static str> {
    non_blank(js_trim(input))?;
    Ok(input)
}

fn trim_git_ref(input: &str) -> Result<&str, &'static str> {
    non_blank(input.trim_matches(|c| matches!(c, '\t'..='\r' | ' ')))
}

fn trim_cli_args(input: &str) -> Result<&str, &'static str> {
    let start = input.trim_start_matches(is_js_space);
    let trimmed = start.trim_end_matches(is_js_space);
    if trimmed.ends_with('\\') {
        Ok(&start[..trimmed.len()
            + start[trimmed.len()..]
                .chars()
                .next()
                .map_or(0, char::len_utf8)])
    } else {
        Ok(trimmed)
    }
}

/// Error-shaped defects retain their cause. Other JSON values pass through unchanged.
#[derive(Debug, PartialEq)]
pub enum Defect {
    Error {
        name: String,
        message: String,
        cause: Option<Box<Defect>>,
        stack: Option<String>,
    },
    Json(Value),
}

impl Defect {
    pub fn from_error(name: impl Into<String>, error: &dyn std::error::Error) -> Self {
        Self::Error {
            name: name.into(),
            message: error.to_string(),
            cause: error
                .source()
                .map(|source| Box::new(Self::from_error("Error", source))),
            stack: None,
        }
    }

    pub fn to_json(&self, include_stack: bool) -> Value {
        match self {
            Self::Json(value) => value.clone(),
            Self::Error {
                name,
                message,
                cause,
                stack,
            } => {
                let mut fields = serde_json::Map::new();
                fields.insert("name".into(), name.as_str().into());
                fields.insert("message".into(), message.as_str().into());
                if include_stack && let Some(stack) = stack {
                    fields.insert("stack".into(), stack.as_str().into());
                }
                if let Some(cause) = cause {
                    fields.insert("cause".into(), cause.to_json(include_stack));
                }
                Value::Object(fields)
            }
        }
    }
}

impl<'de> Deserialize<'de> for Defect {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        fn decode(value: Value) -> Defect {
            match value {
                Value::Object(mut fields)
                    if fields.get("message").is_some_and(Value::is_string) =>
                {
                    let mut text = |key: &str| match fields.shift_remove(key) {
                        Some(Value::String(text)) => Some(text),
                        _ => None,
                    };
                    let name = text("name").unwrap_or_else(|| "Error".into());
                    let message = text("message").unwrap_or_default();
                    let stack = text("stack");
                    let cause = fields
                        .shift_remove("cause")
                        .map(|cause| Box::new(decode(cause)));
                    Defect::Error {
                        name,
                        message,
                        cause,
                        stack,
                    }
                }
                other => Defect::Json(other),
            }
        }

        Value::deserialize(deserializer).map(decode)
    }
}

impl Serialize for Defect {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json(false).serialize(serializer)
    }
}

pub mod date_time_utc;
