//! The Rust port of `packages/shared/src/oauthScope.ts`.

#![forbid(unsafe_code)]

use serde_json::Value;

/// The original's OAUTH_SCOPE_TOKEN regex: printable ASCII (0x21-0x7e) except `"` and backslash, at least one.
fn is_scope_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| matches!(b, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
}

fn dedup(scopes: Vec<&str>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for s in scopes {
        if !out.iter().any(|o| o == s) {
            out.push(s.to_string());
        }
    }
    out
}

fn parse(value: &str) -> Option<Vec<String>> {
    if value.is_empty() {
        return None;
    }
    let scopes: Vec<&str> = value.split(' ').collect();
    scopes
        .iter()
        .all(|s| is_scope_token(s))
        .then(|| dedup(scopes))
}

/// Port of `parseOAuthScope` (`packages/shared/src/oauthScope.ts:20`).
pub fn parse_o_auth_scope(value: String) -> Result<Option<Vec<String>>, String> {
    Ok(parse(&value))
}

/// Port of `encodeOAuthScope` (`packages/shared/src/oauthScope.ts:33`).
pub fn encode_o_auth_scope(scopes: Vec<String>) -> Result<String, String> {
    let invalid = scopes.iter().any(|s| !is_scope_token(s));
    let duplicated = scopes
        .iter()
        .enumerate()
        .any(|(i, s)| scopes[..i].contains(s));
    if scopes.is_empty() || invalid || duplicated {
        return Err(
            "OAuthScopeEncodingError: OAuth scopes must be non-empty, syntactically valid, and unique."
                .into(),
        );
    }
    Ok(scopes.join(" "))
}

/// Port of `oauthScopeSetEquals` (`packages/shared/src/oauthScope.ts:53`).
pub fn oauth_scope_set_equals(value: String, expected_scopes: Vec<String>) -> Result<bool, String> {
    let Some(scopes) = parse(&value) else {
        return Ok(false);
    };
    let distinct_expected = dedup(expected_scopes.iter().map(String::as_str).collect()).len();
    Ok(scopes.len() == distinct_expected && scopes.iter().all(|s| expected_scopes.contains(s)))
}

fn is_undefined(v: &Value) -> bool {
    v.as_object().is_some_and(|o| o.contains_key("$undefined"))
}

/// Port of `parseAllowedOAuthScope` (`packages/shared/src/oauthScope.ts:62`).
pub fn parse_allowed_o_auth_scope(input: serde_json::Value) -> Result<Option<Vec<String>>, String> {
    if input.is_null() || is_undefined(&input) {
        return Err("TypeError: Cannot read properties of null (reading 'value')".into());
    }
    let get = |k: &str| {
        input
            .as_object()
            .and_then(|o| o.get(k))
            .filter(|v| !is_undefined(v))
    };
    // `parseOAuthScope(value)` reads `value.length`, then calls `value.split`.
    let scopes = match get("value") {
        Some(Value::String(s)) => parse(s),
        Some(Value::Array(a)) if a.is_empty() => None,
        Some(Value::Object(o)) if o.get("length").and_then(Value::as_f64) == Some(0.0) => None,
        Some(Value::Null) | None => {
            return Err("TypeError: Cannot read properties of undefined (reading 'length')".into());
        }
        Some(_) => return Err("TypeError: value.split is not a function".into()),
    };
    let Some(scopes) = scopes else {
        return Ok(None);
    };
    let Some(allowed) = get("allowedScopes")
        .and_then(|a| a.get("$set"))
        .and_then(Value::as_array)
    else {
        return Err("TypeError: input.allowedScopes.has is not a function".into());
    };
    let allowed = |s: &String| allowed.iter().any(|a| a.as_str() == Some(s.as_str()));
    Ok(scopes.iter().all(allowed).then_some(scopes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_keeps_first_occurrence_order() {
        assert_eq!(parse("b a b"), Some(vec!["b".to_string(), "a".to_string()]));
        assert_eq!(parse("a  b"), None);
    }
}
