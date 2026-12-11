//! Effect Schema decode and encode for orchestration V2 payloads, interpreted from the
//! description `scripts/gen-schemas.mjs` writes from the contracts' own schema ASTs.
//! `Invalid` means the original's decode fails too; `Unsupported` means Rust cannot tell, so the
//! caller sends the request to the original.

use std::collections::HashMap;
use std::sync::OnceLock;

use codec_rs::js::{js_trim, number};
use codec_rs::schema::date_time_utc::date_parse;
use regex::Regex;
use serde_json::{Map, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fail {
    Invalid,
    Unsupported,
}

type Out = Result<Option<Value>, Fail>;

enum Check {
    Int,
    Finite,
    Gte(f64),
    Lte(f64),
    Gt(f64),
    Lt(f64),
    MaxLen(f64),
    MinLen(f64),
    NonBlank,
    NonBlankAscii,
    Pattern(Option<Regex>),
    /// A refinement the description could not name: reached, it needs the original.
    Opaque,
}

enum Tr {
    Trim,
    TrimAscii,
    Default(Value),
    Catch(Value),
    Swap,
    ModelSelection,
    LegacyOptions,
    SubagentSource,
    /// OrchestrationMessageContext.records: each record decoded alone, undecodable ones dropped.
    ContextRecords(usize),
}

enum Shape {
    Str,
    Num,
    Bool,
    Null,
    Undefined,
    Any,
    Lit(Value),
    Ref(usize),
    Union(Vec<usize>),
    Arr(usize),
    Obj {
        props: Vec<(String, usize)>,
        index: Option<(usize, usize)>,
    },
    Date(usize),
    Transform {
        tr: Tr,
        from: usize,
        to: usize,
    },
    Opaque,
}

struct Node {
    shape: Shape,
    checks: Vec<Check>,
    optional: bool,
}

pub struct Schemas {
    nodes: Vec<Node>,
    roots: HashMap<String, usize>,
}

pub fn schemas() -> &'static Schemas {
    static SCHEMAS: OnceLock<Schemas> = OnceLock::new();
    SCHEMAS.get_or_init(|| {
        Schemas::parse(include_str!("../schemas/orchestration_v2.json"))
            .expect("generated schema description")
    })
}

/// Patterns whose JS meaning the regex crate reproduces; any other source is `Unsupported`.
fn pattern(source: &str, flags: &str) -> Option<Regex> {
    const KNOWN: [&str; 6] = [
        "^[a-zA-Z][a-zA-Z0-9_-]*$",
        "^[a-z][a-z0-9-]*$",
        "^[A-Za-z0-9._-]+$",
        "^[a-z0-9_-]+$",
        "^image\\/",
        "^data:image\\/png;base64,",
    ];
    if !KNOWN.contains(&source) {
        return None;
    }
    // JS `i` without `u` folds ASCII letters only.
    let prefix = match flags {
        "" | "u" => "",
        "i" => "(?i-u)",
        _ => return None,
    };
    Regex::new(&format!("{prefix}{}", source.replace("\\/", "/"))).ok()
}

impl Schemas {
    fn parse(text: &str) -> Option<Schemas> {
        let doc: Value = serde_json::from_str(text).ok()?;
        let roots = doc["roots"]
            .as_object()?
            .iter()
            .map(|(k, v)| Some((k.clone(), v.as_u64()? as usize)))
            .collect::<Option<_>>()?;
        let nodes = doc["nodes"]
            .as_array()?
            .iter()
            .map(parse_node)
            .collect::<Option<_>>()?;
        Some(Schemas { nodes, roots })
    }

    pub fn decode(&self, root: &str, value: &Value) -> Result<Value, Fail> {
        let id = *self.roots.get(root).ok_or(Fail::Unsupported)?;
        self.dec(id, Some(value))?.ok_or(Fail::Invalid)
    }

    pub fn encode(&self, root: &str, value: &Value) -> Result<Value, Fail> {
        let id = *self.roots.get(root).ok_or(Fail::Unsupported)?;
        self.enc(id, Some(value))?.ok_or(Fail::Invalid)
    }

    /// `decode` from a stored JSON column, as `Schema.fromJsonString` reads it.
    pub fn decode_json(&self, root: &str, text: &str) -> Result<Value, Fail> {
        // serde_json refuses lone surrogates and out-of-range numbers that JSON.parse accepts.
        let value: Value = serde_json::from_str(text).map_err(|_| Fail::Unsupported)?;
        self.decode(root, &value)
    }

    fn dec(&self, id: usize, input: Option<&Value>) -> Out {
        let node = &self.nodes[id];
        let Some(value) = input else {
            return match &node.shape {
                Shape::Transform { tr, from, to } => {
                    let raw = self.dec(*from, None)?;
                    match (tr, raw) {
                        (Tr::Default(default), None) => self.dec(*to, Some(default)),
                        (_, None) => Ok(None),
                        (_, Some(_)) => Err(Fail::Unsupported),
                    }
                }
                Shape::Date(from) => self.dec(*from, None),
                Shape::Ref(to) => self.dec(*to, None),
                _ if node.optional => Ok(None),
                _ => Err(Fail::Invalid),
            };
        };
        let out = match &node.shape {
            Shape::Opaque => return Err(Fail::Unsupported),
            Shape::Ref(to) => return self.dec(*to, Some(value)),
            Shape::Union(members) => return self.union(members, value, Self::dec),
            Shape::Transform {
                tr: Tr::Catch(fallback),
                from,
                to,
            } => {
                return match self.dec(*from, Some(value)).and_then(|raw| match raw {
                    Some(raw) => self.dec(*to, Some(&raw)),
                    None => Ok(None),
                }) {
                    Err(Fail::Invalid) => Ok(Some(fallback.clone())),
                    other => other,
                };
            }
            Shape::Transform { tr, from, to } => {
                let Some(raw) = self.dec(*from, Some(value))? else {
                    return Ok(None);
                };
                let decoded = self.decode_tr(tr, *from, *to, raw)?;
                return self.dec(*to, Some(&decoded));
            }
            Shape::Date(from) => {
                let Some(Value::String(text)) = self.dec(*from, Some(value))? else {
                    return Err(Fail::Invalid);
                };
                let millis = date_parse(&text);
                if millis.is_nan() {
                    return Err(Fail::Invalid);
                }
                Value::String(iso(millis as i64).ok_or(Fail::Invalid)?)
            }
            Shape::Arr(item) => {
                let items = value.as_array().ok_or(Fail::Invalid)?;
                let mut out = Vec::with_capacity(items.len());
                for item_value in items {
                    out.push(self.dec(*item, Some(item_value))?.ok_or(Fail::Invalid)?);
                }
                Value::Array(out)
            }
            Shape::Obj { props, index } => self.object(props, *index, value, Self::dec)?,
            _ => self.primitive(node, value)?,
        };
        self.check(node, &out)?;
        Ok(Some(out))
    }

    fn enc(&self, id: usize, input: Option<&Value>) -> Out {
        let node = &self.nodes[id];
        let Some(value) = input else {
            return match &node.shape {
                Shape::Transform { from, .. } | Shape::Date(from) => self.enc(*from, None),
                Shape::Ref(to) => self.enc(*to, None),
                _ if node.optional => Ok(None),
                _ => Err(Fail::Invalid),
            };
        };
        let out = match &node.shape {
            Shape::Opaque => return Err(Fail::Unsupported),
            Shape::Ref(to) => return self.enc(*to, Some(value)),
            Shape::Union(members) => return self.union(members, value, Self::enc),
            Shape::Transform { tr, from, to } => {
                let Some(typed) = self.enc(*to, Some(value))? else {
                    return Ok(None);
                };
                let encoded = self.encode_tr(tr, *from, *to, typed)?;
                return self.enc(*from, Some(&encoded));
            }
            // The type side already holds the ISO text the wire sends.
            Shape::Date(from) => {
                return match value {
                    Value::String(_) => self.enc(*from, Some(value)),
                    _ => Err(Fail::Invalid),
                };
            }
            Shape::Arr(item) => {
                let items = value.as_array().ok_or(Fail::Invalid)?;
                let mut out = Vec::with_capacity(items.len());
                for item_value in items {
                    out.push(self.enc(*item, Some(item_value))?.ok_or(Fail::Invalid)?);
                }
                Value::Array(out)
            }
            Shape::Obj { props, index } => self.object(props, *index, value, Self::enc)?,
            _ => self.primitive(node, value)?,
        };
        self.check(node, &out)?;
        Ok(Some(out))
    }

    fn union(
        &self,
        members: &[usize],
        value: &Value,
        step: fn(&Self, usize, Option<&Value>) -> Out,
    ) -> Out {
        for member in members {
            match step(self, *member, Some(value)) {
                Err(Fail::Invalid) => continue,
                other => return other,
            }
        }
        Err(Fail::Invalid)
    }

    fn object(
        &self,
        props: &[(String, usize)],
        index: Option<(usize, usize)>,
        value: &Value,
        step: fn(&Self, usize, Option<&Value>) -> Out,
    ) -> Result<Value, Fail> {
        let input = match value {
            Value::Object(input) => input,
            // Effect reads an array's own keys as a struct; nothing stored should be one.
            Value::Array(_) => return Err(Fail::Unsupported),
            _ => return Err(Fail::Invalid),
        };
        let mut out = Map::new();
        for (key, prop) in props {
            if let Some(v) = step(self, *prop, input.get(key))? {
                out.insert(key.clone(), v);
            }
        }
        if let Some((key_node, value_node)) = index {
            for (key, v) in input {
                if props.iter().any(|(name, _)| name == key) {
                    return Err(Fail::Unsupported);
                }
                let key_value = Value::String(key.clone());
                // A key the key schema would rewrite or refuse is outside what Rust verified.
                if step(self, key_node, Some(&key_value)) != Ok(Some(key_value.clone())) {
                    return Err(Fail::Unsupported);
                }
                if let Some(v) = step(self, value_node, Some(v))? {
                    out.insert(key.clone(), v);
                }
            }
        }
        Ok(Value::Object(out))
    }

    fn primitive(&self, node: &Node, value: &Value) -> Result<Value, Fail> {
        let ok = match (&node.shape, value) {
            (Shape::Str, Value::String(_)) | (Shape::Bool, Value::Bool(_)) => true,
            (Shape::Null, Value::Null) | (Shape::Any, _) => true,
            (Shape::Num, Value::Number(n)) => {
                return Ok(number(n.as_f64().ok_or(Fail::Unsupported)?));
            }
            (Shape::Lit(literal), _) => literal_eq(literal, value),
            _ => false,
        };
        if ok {
            Ok(value.clone())
        } else {
            Err(Fail::Invalid)
        }
    }

    fn check(&self, node: &Node, value: &Value) -> Result<(), Fail> {
        for check in &node.checks {
            let ok = match (check, value) {
                // Effect's `isInt` is `Number.isSafeInteger`.
                (Check::Int, Value::Number(n)) => n
                    .as_f64()
                    .is_some_and(|x| x.fract() == 0.0 && x.abs() <= 9_007_199_254_740_991.0),
                (Check::Finite, Value::Number(_)) => true,
                (Check::Gte(m), Value::Number(n)) => n.as_f64().is_some_and(|x| x >= *m),
                (Check::Lte(m), Value::Number(n)) => n.as_f64().is_some_and(|x| x <= *m),
                (Check::Gt(m), Value::Number(n)) => n.as_f64().is_some_and(|x| x > *m),
                (Check::Lt(m), Value::Number(n)) => n.as_f64().is_some_and(|x| x < *m),
                (Check::MaxLen(m), _) => length(value).ok_or(Fail::Unsupported)? as f64 <= *m,
                (Check::MinLen(m), _) => length(value).ok_or(Fail::Unsupported)? as f64 >= *m,
                (Check::NonBlank, Value::String(s)) => !js_trim(s).is_empty(),
                (Check::NonBlankAscii, Value::String(s)) => !trim_ascii(s).is_empty(),
                (Check::Pattern(Some(re)), Value::String(s)) => re.is_match(s),
                (Check::Pattern(None), _) => return Err(Fail::Unsupported),
                _ => return Err(Fail::Unsupported),
            };
            if !ok {
                return Err(Fail::Invalid);
            }
        }
        Ok(())
    }

    fn literal(&self, id: usize) -> Option<&Value> {
        match &self.nodes[id].shape {
            Shape::Lit(v) => Some(v),
            _ => None,
        }
    }

    fn decode_tr(&self, tr: &Tr, from: usize, to: usize, raw: Value) -> Result<Value, Fail> {
        Ok(match tr {
            Tr::Trim => string_map(raw, |s| js_trim(s).to_owned())?,
            Tr::TrimAscii => string_map(raw, |s| trim_ascii(s).to_owned())?,
            Tr::Default(_) | Tr::Catch(_) => raw,
            Tr::Swap => self.literal(to).ok_or(Fail::Unsupported)?.clone(),
            Tr::ModelSelection => {
                let raw = raw.as_object().ok_or(Fail::Invalid)?;
                let mut base = Map::new();
                match (raw.get("instanceId"), raw.get("provider")) {
                    (Some(id), _) => {
                        base.insert("instanceId".into(), id.clone());
                    }
                    (None, Some(Value::String(p))) => {
                        base.insert("instanceId".into(), Value::String(p.clone()));
                    }
                    _ => {}
                }
                if let Some(model) = raw.get("model") {
                    base.insert("model".into(), model.clone());
                }
                if let Some(options) = raw.get("options").filter(|o| !o.is_null()) {
                    base.insert("options".into(), options.clone());
                }
                Value::Object(base)
            }
            Tr::LegacyOptions => {
                let record = raw.as_object().ok_or(Fail::Invalid)?;
                let mut entries = Vec::new();
                for (key, value) in record {
                    let id = js_trim(key);
                    if id.is_empty() {
                        continue;
                    }
                    let value = match value {
                        Value::String(s) if !js_trim(s).is_empty() => {
                            Value::String(js_trim(s).to_owned())
                        }
                        Value::Bool(b) => Value::Bool(*b),
                        _ => continue,
                    };
                    entries.push(serde_json::json!({ "id": id, "value": value }));
                }
                // shortcut: JS keeps insertion order with integer keys first, the map sorts keys;
                // two or more options need the original's order.
                if entries.len() > 1 {
                    return Err(Fail::Unsupported);
                }
                Value::Array(entries)
            }
            Tr::SubagentSource => {
                let raw = raw.as_object().ok_or(Fail::Invalid)?;
                let mut out = Map::new();
                out.insert("kind".into(), Value::String("subagent".into()));
                if let Some(child) = raw.get("childThreadId") {
                    out.insert("childThreadId".into(), child.clone());
                }
                let _ = from;
                Value::Object(out)
            }
            Tr::ContextRecords(element) => {
                let records = raw.as_array().ok_or(Fail::Invalid)?;
                // The serialized-length filter (16M UTF-16 units) holds whenever the UTF-8 text does.
                if Value::Array(records.clone()).to_string().len() > 16_000_000 {
                    return Err(Fail::Unsupported);
                }
                let mut kept = Vec::new();
                for record in records {
                    match self.dec(*element, Some(record)) {
                        Ok(Some(value)) => kept.push(value),
                        Ok(None) | Err(Fail::Invalid) => {}
                        Err(Fail::Unsupported) => return Err(Fail::Unsupported),
                    }
                }
                unique_context_ids(&kept)?;
                Value::Array(kept)
            }
        })
    }

    fn encode_tr(&self, tr: &Tr, from: usize, _to: usize, typed: Value) -> Result<Value, Fail> {
        Ok(match tr {
            Tr::Trim => string_map(typed, |s| js_trim(s).to_owned())?,
            Tr::TrimAscii => string_map(typed, |s| trim_ascii(s).to_owned())?,
            Tr::Default(_) | Tr::Catch(_) => typed,
            Tr::Swap => self.literal(from).ok_or(Fail::Unsupported)?.clone(),
            Tr::ModelSelection => {
                let typed = typed.as_object().ok_or(Fail::Invalid)?;
                let mut base = Map::new();
                for key in ["instanceId", "model", "options"] {
                    if let Some(v) = typed.get(key) {
                        base.insert(key.into(), v.clone());
                    }
                }
                Value::Object(base)
            }
            // Arrays encode through the union's first member; reaching this needs the original.
            Tr::LegacyOptions => return Err(Fail::Unsupported),
            Tr::ContextRecords(element) => {
                let records = typed.as_array().ok_or(Fail::Invalid)?;
                unique_context_ids(records)?;
                let encoded = records
                    .iter()
                    .map(|r| {
                        self.enc(*element, Some(r))
                            .ok()
                            .flatten()
                            .ok_or(Fail::Unsupported)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Value::Array(encoded)
            }
            Tr::SubagentSource => {
                let typed = typed.as_object().ok_or(Fail::Invalid)?;
                let mut out = Map::new();
                out.insert("kind".into(), Value::String("background_task".into()));
                out.insert("work".into(), Value::String("subagent".into()));
                if let Some(child) = typed.get("childThreadId") {
                    out.insert("childThreadId".into(), child.clone());
                }
                Value::Object(out)
            }
        })
    }
}

fn unique_context_ids(records: &[Value]) -> Result<(), Fail> {
    let mut seen = std::collections::HashSet::new();
    for record in records {
        // `Set` of `contextId`s: a record without one counts as `undefined`.
        if !seen.insert(record.get("contextId").map(Value::to_string)) {
            return Err(Fail::Invalid);
        }
    }
    Ok(())
}

fn parse_node(raw: &Value) -> Option<Node> {
    let idx = |key: &str| raw.get(key).and_then(Value::as_u64).map(|n| n as usize);
    let shape = if let Some(tr) = raw.get("tr").and_then(Value::as_str) {
        let tr = match tr {
            "trim" => Tr::Trim,
            "trimAscii" => Tr::TrimAscii,
            "default" => Tr::Default(raw.get("value")?.clone()),
            "catch" => Tr::Catch(raw.get("value")?.clone()),
            "swap" => Tr::Swap,
            "modelSelection" => Tr::ModelSelection,
            "legacyOptions" => Tr::LegacyOptions,
            "subagentSource" => Tr::SubagentSource,
            "contextRecords" => Tr::ContextRecords(idx("element")?),
            _ => return None,
        };
        Shape::Transform {
            tr,
            from: idx("from")?,
            to: idx("type")?,
        }
    } else {
        match raw.get("t")?.as_str()? {
            "str" => Shape::Str,
            "num" => Shape::Num,
            "bool" => Shape::Bool,
            "null" => Shape::Null,
            "undef" => Shape::Undefined,
            "any" => Shape::Any,
            "lit" => Shape::Lit(raw.get("v")?.clone()),
            "ref" => Shape::Ref(idx("to")?),
            "date" => Shape::Date(idx("from")?),
            "opaque" => Shape::Opaque,
            "arr" => Shape::Arr(idx("of")?),
            "union" => Shape::Union(
                raw.get("of")?
                    .as_array()?
                    .iter()
                    .map(|v| v.as_u64().map(|n| n as usize))
                    .collect::<Option<_>>()?,
            ),
            "obj" => Shape::Obj {
                props: raw
                    .get("props")?
                    .as_array()?
                    .iter()
                    .map(|p| Some((p.get(0)?.as_str()?.to_owned(), p.get(1)?.as_u64()? as usize)))
                    .collect::<Option<_>>()?,
                index: match (idx("keys"), idx("values")) {
                    (Some(k), Some(v)) => Some((k, v)),
                    _ => None,
                },
            },
            _ => return None,
        }
    };
    let checks = match raw.get("checks") {
        None => Vec::new(),
        Some(list) => list
            .as_array()?
            .iter()
            .map(|c| {
                let n = || c.get("n").and_then(Value::as_f64);
                Some(match c.get("c")?.as_str()? {
                    "int" => Check::Int,
                    "finite" => Check::Finite,
                    "gte" => Check::Gte(n()?),
                    "lte" => Check::Lte(n()?),
                    "gt" => Check::Gt(n()?),
                    "lt" => Check::Lt(n()?),
                    "maxLen" => Check::MaxLen(n()?),
                    "minLen" => Check::MinLen(n()?),
                    "nonBlank" => Check::NonBlank,
                    "nonBlankAscii" => Check::NonBlankAscii,
                    "opaque" => Check::Opaque,
                    "pattern" => Check::Pattern(pattern(
                        c.get("source")?.as_str()?,
                        c.get("flags").and_then(Value::as_str).unwrap_or(""),
                    )),
                    _ => return None,
                })
            })
            .collect::<Option<_>>()?,
    };
    let optional = raw.get("opt").and_then(Value::as_bool).unwrap_or(false);
    Some(Node {
        shape,
        checks,
        optional,
    })
}

fn literal_eq(literal: &Value, value: &Value) -> bool {
    match (literal, value) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        _ => literal == value,
    }
}

/// JS `length`: UTF-16 units of a string, items of an array.
fn length(value: &Value) -> Option<usize> {
    match value {
        Value::String(s) => Some(s.encode_utf16().count()),
        Value::Array(items) => Some(items.len()),
        _ => None,
    }
}

fn trim_ascii(s: &str) -> &str {
    s.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r'))
}

fn string_map(value: Value, f: impl Fn(&str) -> String) -> Result<Value, Fail> {
    match value {
        Value::String(s) => Ok(Value::String(f(&s))),
        _ => Err(Fail::Invalid),
    }
}

/// `Date.prototype.toISOString` of epoch milliseconds.
pub fn iso(millis: i64) -> Option<String> {
    #[derive(serde::Serialize)]
    struct Iso(#[serde(with = "codec_rs::schema::date_time_utc")] i64);
    match serde_json::to_value(Iso(millis)).ok()? {
        Value::String(s) => Some(s),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn description_loads() {
        let s = schemas();
        assert_eq!(s.roots.len(), 18);
        let run = s.decode("plan", &serde_json::json!({})).unwrap_err();
        assert_eq!(run, Fail::Invalid);
    }

    /// Run by `scripts/check-schemas.mjs`, which records the original's decode and wire encode.
    #[test]
    #[ignore = "needs the oracle file from scripts/check-schemas.mjs"]
    fn schema_matches_original() {
        let path = std::env::var("T3_SCHEMA_ORACLE").expect("T3_SCHEMA_ORACLE");
        let oracle: Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("oracle")).expect("json");
        let cases = oracle["cases"].as_array().expect("cases");
        let s = schemas();
        let clip = |v: &str| v.chars().take(500).collect::<String>();
        let mut failures = Vec::new();
        let mut fallbacks: HashMap<String, usize> = HashMap::new();
        for case in cases {
            let root = case["root"].as_str().expect("root");
            let input = case["input"].as_str().expect("input");
            let actual = s
                .decode_json(root, input)
                .and_then(|typed| s.encode(root, &typed));
            match (case.get("result"), &actual) {
                (_, Err(Fail::Unsupported)) => {
                    *fallbacks.entry(root.to_owned()).or_default() += 1;
                    if std::env::var_os("T3_SCHEMA_SHOW_FALLBACKS").is_some() {
                        eprintln!("fallback {root} {}", clip(input));
                    }
                }
                (Some(expected), Ok(actual)) if expected == actual => {}
                (None, Err(Fail::Invalid)) => {}
                (expected, _) => failures.push(format!(
                    "{root} {}\n  original: {}\n  rust:     {}",
                    clip(input),
                    expected.map_or("error".into(), |v| clip(&v.to_string())),
                    actual.map_or_else(|e| format!("{e:?}"), |v| clip(&v.to_string())),
                )),
            }
        }
        for failure in failures.iter().take(15) {
            eprintln!("{failure}");
        }
        eprintln!("fallbacks: {fallbacks:?}");
        eprintln!(
            "{}/{} payloads match",
            cases.len() - failures.len(),
            cases.len()
        );
        assert!(failures.is_empty());
    }
}
