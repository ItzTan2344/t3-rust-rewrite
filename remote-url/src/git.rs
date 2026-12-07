use std::sync::LazyLock;

use codec_rs::js::js_trim;
use regex::Regex;
use serde_json::{Value, json};

/// JS `\s` inside a character class.
const JS_SPACE: &str = r"\t\n\x0B\x0C\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}";

static GIT_REMOTE_HELPER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r"^[{JS_SPACE}]*([A-Za-z][A-Za-z0-9+.\-]*)::((?s:.*))$"
    ))
    .unwrap()
});
static SCP_STYLE: LazyLock<Regex> = LazyLock::new(|| {
    let s = JS_SPACE;
    Regex::new(&format!(
        r"^(?:[^\-@/\\:{s}][^/\\:{s}]*@)?(\[[0-9a-fA-F:.]+\]|[^@:/\\{s}\[\]]+):/?((?:[^/{s}]| )+(?:/+(?:[^/{s}]| )+)+)$"
    ))
    .unwrap()
});
static SLASHES: LazyLock<Regex> = LazyLock::new(|| Regex::new("/+").unwrap());
static URL_LIKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([a-z][a-z0-9+.\-]*)://(?:([^/?#]*)@)?([^?#]*)").unwrap());

pub fn strip_git_suffix(path: &str) -> &str {
    let n = path.len();
    if n >= 4 && path.is_char_boundary(n - 4) && path[n - 4..].eq_ignore_ascii_case(".git") {
        &path[..n - 4]
    } else {
        path
    }
}

pub fn trim_trailing_slashes(s: &str) -> &str {
    s.trim_end_matches('/')
}

pub fn lower_case_remote(value: &str, drop_suffix: bool) -> String {
    let trimmed = trim_trailing_slashes(js_trim(value));
    let kept = if drop_suffix {
        strip_git_suffix(trimmed)
    } else {
        trimmed
    };
    kept.to_lowercase()
}

/// `decodeURIComponent`: `None` where it throws `URIError`.
pub fn decode_uri_component(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3)?;
            out.push(
                u8::from_str_radix(hex, 16)
                    .ok()
                    .filter(|_| hex.bytes().all(|b| b.is_ascii_hexdigit()))?,
            );
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

pub fn encode_uri_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn canonical_path_segment(segment: &str) -> String {
    match decode_uri_component(segment) {
        Some(decoded) => encode_uri_component(&decoded.to_lowercase()).to_lowercase(),
        None => segment.to_lowercase(),
    }
}

pub fn canonical_path(path: &str) -> String {
    path.split('/')
        .map(canonical_path_segment)
        .collect::<Vec<_>>()
        .join("/")
}

/// Port of `canonicalRepositoryPath` (`packages/shared/src/git.ts:148`).
pub fn canonical_repository_path(path: String) -> Result<String, String> {
    Ok(canonical_path(&path))
}

pub fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0 && !x.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) => true,
        Value::Object(_) => {
            !codec_rs::js::is_undefined_marker(value)
                && codec_rs::js::num_marker(value).is_none_or(|x| x != 0.0 && !x.is_nan())
        }
    }
}

/// Node's `URL#hostname`, or `None` where `new URL` throws.
pub fn url_hostname(input: &str) -> Option<String> {
    let url = url::Url::parse(input).ok()?;
    Some(url.host_str().unwrap_or("").to_string())
}

pub fn parse_remote(value: &str, keep_git_suffix: bool) -> Option<(String, String)> {
    if GIT_REMOTE_HELPER.is_match(value) {
        return None;
    }
    let drop = |path: &str| -> String {
        if keep_git_suffix {
            path.to_string()
        } else {
            strip_git_suffix(path).to_string()
        }
    };
    let normalized = lower_case_remote(value, false);
    let lower_trimmed = js_trim(value).to_lowercase();
    if ["ssh://", "http://", "https://", "git://"]
        .iter()
        .any(|p| normalized.starts_with(p))
    {
        let url = url::Url::parse(&lower_trimmed).ok()?;
        let path = canonical_path(trim_trailing_slashes(url.path()));
        let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        let host = url.host_str().unwrap_or("");
        if !host.is_empty() && segments.len() > 1 {
            let joined = drop(&segments.join("/"));
            return Some((host.to_string(), trim_trailing_slashes(&joined).to_string()));
        }
    }
    let is_drive = normalized.len() >= 2
        && normalized.as_bytes()[0].is_ascii_lowercase()
        && normalized.as_bytes()[1] == b':';
    if is_drive {
        return None;
    }
    let caps = SCP_STYLE.captures(&normalized)?;
    let scp_host = caps.get(1)?.as_str();
    let scp_path = caps.get(2)?.as_str();
    if scp_host.is_empty() || scp_path.is_empty() {
        return None;
    }
    let collapsed = SLASHES.replace_all(scp_path, "/");
    let path = trim_trailing_slashes(&drop(&canonical_path(&collapsed))).to_string();
    if !scp_host.starts_with('[') {
        return Some((scp_host.to_string(), path));
    }
    url_hostname(&format!("ssh://{scp_host}")).map(|host| (host, path))
}

/// Port of `parseGitRemoteRepository` (`packages/shared/src/git.ts:165`).
pub fn parse_git_remote_repository(
    value: String,
    options: Option<serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    let keep = options
        .as_ref()
        .and_then(|o| o.get("keepGitSuffix"))
        .is_some_and(is_truthy);
    Ok(parse_remote(&value, keep).map(|(host, path)| json!({"host": host, "path": path})))
}

/// Port of `normalizeGitRemoteUrl` (`packages/shared/src/git.ts:217`).
pub fn normalize_git_remote_url(value: String) -> Result<String, String> {
    Ok(normalize(&value))
}

pub fn normalize(value: &str) -> String {
    if let Some(helper) = GIT_REMOTE_HELPER.captures(value) {
        return format!("{}::{}", helper[1].to_lowercase(), normalize(&helper[2]));
    }
    if let Some((host, path)) = parse_remote(value, false) {
        return format!("{host}/{path}");
    }
    let remote = lower_case_remote(value, true);
    let Some(url) = URL_LIKE.captures(&remote) else {
        return remote;
    };
    let scheme = &url[1];
    let userinfo = url.get(2).map_or("", |m| m.as_str());
    let rest = url.get(3).map_or("", |m| m.as_str());
    let user = userinfo.split_once(':').map_or(userinfo, |(user, _)| user);
    let login = if scheme == "ssh" && !user.is_empty() {
        format!("{user}@")
    } else {
        String::new()
    };
    lower_case_remote(&format!("{scheme}://{login}{rest}"), true)
}
