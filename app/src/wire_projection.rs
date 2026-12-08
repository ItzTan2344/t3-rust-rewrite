//! WireProjection.ts and the toolOutput.ts helpers it calls: what a thread projection's records
//! look like on the wire. Values are the decoded (Type) form `schema.rs` yields; `None` means the
//! original must answer.

use codec_rs::js::{is_js_space, js_number_string, js_trim};
use regex::Regex;
use serde_json::{Map, Value, json};
use std::sync::LazyLock;

const MAX_WIRE_CHECKPOINT_FILES: usize = 200;
const MAX_DETAIL_STRING_BYTES: usize = 32_768;
const MAX_DYNAMIC_VALUE_BYTES: usize = 16_384;
const TRUNCATION_MARKER: &str = "\n… output truncated for transport";

/// `Buffer.byteLength(JSON.stringify(value), "utf8")`.
pub fn json_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(n) => n.as_f64().map_or(4, |x| js_number_string(x).len()),
        Value::String(s) => string_bytes(s),
        Value::Array(items) => {
            2 + items.iter().map(json_bytes).sum::<usize>() + items.len().saturating_sub(1)
        }
        Value::Object(map) => {
            2 + map
                .iter()
                .map(|(k, v)| string_bytes(k) + 1 + json_bytes(v))
                .sum::<usize>()
                + map.len().saturating_sub(1)
        }
    }
}

fn string_bytes(s: &str) -> usize {
    2 + s
        .chars()
        .map(|c| match c {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        })
        .sum::<usize>()
}

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

/// WireProjection.truncateDetail: at most `max_bytes` UTF-8 bytes, the marker included.
pub fn truncate_detail(value: &str, max_bytes: usize) -> String {
    if utf16_len(value) <= max_bytes && value.len() <= max_bytes {
        return value.to_owned();
    }
    let budget = max_bytes - TRUNCATION_MARKER.len();
    // `value.slice(0, budget)` in UTF-16 units; a split pair encodes as U+FFFD, as Buffer.from does.
    let units: Vec<u16> = value.encode_utf16().take(budget).collect();
    let prefix = String::from_utf16_lossy(&units);
    let bytes = &prefix.as_bytes()[..prefix.len().min(budget)];
    // The streaming decoder withholds a split final sequence.
    let kept = match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(&bytes[..e.valid_up_to()]).unwrap_or_default(),
    };
    format!("{kept}{TRUNCATION_MARKER}")
}

/// WireProjection.summarizeDynamicValue.
fn summarize_dynamic_value(value: &Value) -> Value {
    let serialized: Vec<u16> = match value {
        Value::String(s) if utf16_len(s) > MAX_DYNAMIC_VALUE_BYTES => s.encode_utf16().collect(),
        _ => {
            if json_bytes(value) <= MAX_DYNAMIC_VALUE_BYTES {
                return value.clone();
            }
            match value {
                Value::String(s) => s.encode_utf16().collect(),
                _ => value.to_string().encode_utf16().collect(),
            }
        }
    };
    let is_space = |u: u16| char::from_u32(u32::from(u)).is_some_and(is_js_space);
    let start = serialized.iter().position(|u| !is_space(*u));
    let mut first_line: Vec<u16> = if start.is_none() {
        "Large tool output".encode_utf16().collect()
    } else {
        Vec::new()
    };
    let mut pending_space = false;
    for &unit in &serialized[start.unwrap_or(serialized.len())..] {
        if unit == u16::from(b'\n') {
            break;
        }
        if is_space(unit) {
            pending_space = true;
            continue;
        }
        if pending_space {
            first_line.push(u16::from(b' '));
        }
        first_line.push(unit);
        pending_space = false;
        if first_line.len() > 160 {
            break;
        }
    }
    let summary = if first_line.len() <= 160 {
        String::from_utf16_lossy(&first_line)
    } else {
        let last = first_line[158];
        let end = if (0xd800..=0xdbff).contains(&last) {
            158
        } else {
            159
        };
        let head = String::from_utf16_lossy(&first_line[..end]);
        format!("{}…", head.trim_end_matches(is_js_space))
    };
    json!({ "summary": summary, "truncated": true })
}

fn has_dynamic_value(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => !js_trim(s).is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        Some(Value::Object(map)) => !map.is_empty(),
        Some(_) => true,
    }
}

static FAILURE_HINT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"enoent|no such|no files found|not found|commandnotfound|not recognized|cannot (?:find path|be found)|exit").unwrap()
});
static FAILURE_ANY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"file not found|no files found|enoent|no such file|commandnotfoundexception|command not found|is not recognized as the name of a cmdlet|a parameter cannot be found that matches parameter name").unwrap()
});
// JS `\s` (Unicode white space and line terminators); `\d` and `\b` are ASCII in JS without `u`.
const JS_SPACE: &str = r"[\t\n\x0B\x0C\r \x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]";
static EXIT_WITH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r"exit(?:ed)? with exit code{JS_SPACE}+[1-9][0-9]*"
    ))
    .unwrap()
});
static EXIT_CODE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(
        r"exit code{JS_SPACE}*[:{}]{JS_SPACE}*[1-9][0-9]*(?-u:\b)",
        &JS_SPACE[1..JS_SPACE.len() - 1]
    ))
    .unwrap()
});

/// toolOutput.toolOutputIndicatesFailure. Patterns are ASCII under `/i` without `u`, so ASCII
/// lowercasing the text first is the same match.
fn tool_output_indicates_failure(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    FAILURE_HINT.is_match(&text)
        && (FAILURE_ANY.is_match(&text)
            || (text.contains("cannot find path") && text.contains("because it does not exist"))
            || (text.contains("is not recognized") && text.contains("the term '"))
            || EXIT_WITH.is_match(&text)
            || EXIT_CODE.is_match(&text))
}

/// toolOutput.commandIndicatesFailure.
fn command_indicates_failure(item: &Map<String, Value>) -> bool {
    if let Some(code) = item.get("exitCode") {
        return code.as_f64() != Some(0.0);
    }
    item.get("outputIndicatesFailure") == Some(&Value::Bool(true))
        || item
            .get("output")
            .and_then(Value::as_str)
            .is_some_and(|output| {
                let units: Vec<u16> = output.encode_utf16().take(32_768).collect();
                tool_output_indicates_failure(&String::from_utf16_lossy(&units))
            })
}

/// The decoded JSON of a string `JSON.parse` reads; `Err` where serde_json and V8 may disagree.
fn js_json_parse(text: &str) -> Result<Option<Value>, ()> {
    match serde_json::from_str::<Value>(text) {
        Ok(value) => Ok(Some(value)),
        Err(e) => {
            let message = e.to_string();
            // V8 reads lone surrogates and out-of-range numbers, and nests deeper than serde_json.
            if message.contains("surrogate")
                || message.contains("hex escape")
                || message.contains("unicode")
                || message.contains("out of range")
                || message.contains("recursion limit")
            {
                Err(())
            } else {
                Ok(None)
            }
        }
    }
}

struct Budget {
    remaining_bytes: i64,
    remaining_nodes: i64,
    exceeded: bool,
}

struct Envelope {
    data: Option<Map<String, Value>>,
    failed: bool,
}

const MAX_ENVELOPE_DEPTH: usize = 4;
const MAX_CONTENT_BLOCKS: usize = 32;
const TERMINAL_OUTPUT_MARKER: &str = "\nCommand output:\n";

/// toolOutput.readResult.
fn read_result(value: Option<&Value>, budget: &mut Budget, depth: usize) -> Result<Envelope, ()> {
    let nothing = Envelope {
        data: None,
        failed: false,
    };
    if depth > MAX_ENVELOPE_DEPTH || {
        let n = budget.remaining_nodes;
        budget.remaining_nodes -= 1;
        n <= 0
    } {
        budget.exceeded = true;
        return Ok(nothing);
    }
    match value {
        Some(Value::String(s)) => {
            if utf16_len(s) as i64 > budget.remaining_bytes
                || s.len() as i64 > budget.remaining_bytes
            {
                budget.exceeded = true;
                return Ok(nothing);
            }
            budget.remaining_bytes -= s.len() as i64;
            match js_json_parse(s)? {
                Some(parsed) => read_result(Some(&parsed), budget, depth + 1),
                None => Ok(nothing),
            }
        }
        Some(Value::Array(blocks)) => {
            if blocks.len() > MAX_CONTENT_BLOCKS {
                budget.exceeded = true;
                return Ok(nothing);
            }
            let mut data = None;
            let mut failed = false;
            for block in blocks {
                let text = block.as_object().and_then(|b| b.get("text"));
                let next = match text {
                    Some(Value::Object(t)) => match t.get("text") {
                        Some(inner) if !inner.is_null() => Some(inner),
                        _ => text,
                    },
                    other => other,
                };
                let result = read_result(next, budget, depth + 1)?;
                if data.is_none() {
                    data = result.data;
                }
                failed |= result.failed;
                if budget.exceeded {
                    break;
                }
            }
            Ok(Envelope { data, failed })
        }
        Some(Value::Object(map)) => {
            let failed = map.get("isError") == Some(&Value::Bool(true))
                || map.get("is_error") == Some(&Value::Bool(true))
                || map.get("_tag").and_then(Value::as_str) == Some("OrchestratorMcpFailure")
                || map.get("error").is_some_and(|e| !e.is_null());
            let terminal = map.get("output").and_then(Value::as_str).unwrap_or("");
            let after_marker = terminal
                .find(TERMINAL_OUTPUT_MARKER)
                .map(|at| Value::String(terminal[at + TERMINAL_OUTPUT_MARKER.len()..].to_owned()));
            let content = [map.get("structuredContent"), map.get("content")]
                .into_iter()
                .flatten()
                .find(|v| !v.is_null())
                .cloned()
                .or(after_marker);
            match content {
                Some(content) => {
                    let nested = read_result(Some(&content), budget, depth + 1)?;
                    Ok(Envelope {
                        failed: failed || nested.failed,
                        data: nested.data,
                    })
                }
                None => Ok(Envelope {
                    data: Some(map.clone()),
                    failed,
                }),
            }
        }
        _ => Ok(nothing),
    }
}

fn bounded_id(value: Option<&Value>) -> Option<String> {
    let s = value?.as_str()?;
    (utf16_len(s) <= 256 && !js_trim(s).is_empty()).then(|| s.to_owned())
}

fn read_entries(
    value: Option<&Value>,
    read: impl Fn(&Map<String, Value>) -> Option<Value>,
) -> Option<Vec<Value>> {
    let items = value?.as_array()?;
    if items.len() > 100 {
        return None;
    }
    items.iter().map(|entry| read(entry.as_object()?)).collect()
}

/// t3McpToolPresentation.resolveT3McpToolId(name) === "t3_thread_read"; `Err` where Rust
/// cannot tell without the full tool table.
fn reads_thread(tool_name: Option<&str>) -> Result<bool, ()> {
    static COMPLETE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"(?i){JS_SPACE}+(?:complete|completed){JS_SPACE}*$"
        ))
        .unwrap()
    });
    // Unicode folding of ASCII letters adds only these two; JS `/i` without `u` does not.
    let Some(name) = tool_name else {
        return Ok(false);
    };
    if name.contains(['\u{212a}', '\u{17f}']) {
        return Err(());
    }
    let label = js_trim(&COMPLETE.replacen(name, 1, "")).to_owned();
    const ANY: &str = r"[^\n\r\x{2028}\x{2029}]";
    static MCP: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(&format!(r"(?i)^mcp__({ANY}+?)__({ANY}+)$")).unwrap());
    static NAMESPACE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"(?i)^(?:t3[-_]code[-_]direct|t3-code|t3_code|t3code)(?:[.:/]|{JS_SPACE}*·{JS_SPACE}*)({ANY}+)$"
        ))
        .unwrap()
    });
    static PREFIXED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r"(?i)^(?:mcp[-_]{{1,2}})?t3[-_ ]?code(?:__|[-_.:/ ])({ANY}+)$"
        ))
        .unwrap()
    });
    const ALIASES: [&str; 5] = [
        "t3-code",
        "t3_code",
        "t3code",
        "t3-code-direct",
        "t3_code_direct",
    ];
    const TARGET: &str = "t3_thread_read";
    if let Some(c) = MCP.captures(&label) {
        return Ok(ALIASES.contains(&c[1].to_ascii_lowercase().as_str()) && &c[2] == TARGET);
    }
    if let Some(c) = NAMESPACE.captures(&label) {
        return Ok(&c[1] == TARGET);
    }
    let candidate = PREFIXED
        .captures(&label)
        .map_or(label.clone(), |c| c[1].to_owned());
    if candidate == TARGET {
        return Ok(true);
    }
    // Whether `candidate` names another known tool decides the rest; only a name ending in the
    // target can still resolve to it.
    if label.len() >= 7
        && label[..7].eq_ignore_ascii_case("t3-code")
        && label.ends_with("_t3_thread_read")
    {
        return Err(());
    }
    Ok(false)
}

/// toolOutput.compactDynamicToolOutput; `Err` where the original's answer needs what Rust
/// leaves out (HTML render and MCP app references, dropped features of ADR-015).
fn compact_dynamic_tool_output(
    value: Option<&Value>,
    tool_name: Option<&str>,
) -> Result<Option<Value>, ()> {
    let reads_thread = reads_thread(tool_name)?;
    let mut budget = Budget {
        remaining_bytes: if reads_thread { 128 * 1024 } else { 16_384 },
        remaining_nodes: 128,
        exceeded: false,
    };
    let result = read_result(value, &mut budget, 0)?;
    let mut output = Map::new();
    if result.failed {
        output.insert("isError".into(), Value::Bool(true));
    }
    let data = if budget.exceeded { None } else { result.data };
    if let Some(data) = data {
        if data
            .get("htmlRender")
            .is_some_and(|v| v.is_object() || v.is_array())
            || data
                .get("t3McpApp")
                .is_some_and(|v| v.is_object() || v.is_array())
        {
            return Err(());
        }
        for key in ["threadId", "messageId", "taskId", "scheduledTaskId"] {
            if let Some(id) = bounded_id(data.get(key)) {
                output.insert(key.into(), Value::String(id));
            }
        }
        if data.get("status").and_then(Value::as_str) == Some("rolled_back") {
            output.insert("status".into(), json!("rolled_back"));
        }
        for key in ["linkedCount", "unlinkedCount"] {
            if let Some(n) = data.get(key).and_then(Value::as_f64)
                && n.fract() == 0.0
                && n.abs() <= 9_007_199_254_740_991.0
            {
                output.insert(key.into(), codec_rs::js::number(n));
            }
        }
        if let Some(created) = data.get("created").and_then(Value::as_bool) {
            output.insert("created".into(), Value::Bool(created));
        }
        if let Some(state @ ("open" | "closed" | "merged")) =
            data.get("state").and_then(Value::as_str)
        {
            output.insert("state".into(), json!(state));
        }
        if let Some(guides) = read_entries(data.get("guides"), |e| {
            match e.get("outcome").and_then(Value::as_str) {
                Some(o @ ("started" | "running" | "failed")) => Some(json!({ "outcome": o })),
                _ => None,
            }
        }) {
            output.insert("guides".into(), Value::Array(guides));
        }
        if let Some(checks) = read_entries(data.get("checks"), |e| {
            e.get("rerun")
                .and_then(Value::as_bool)
                .map(|r| json!({ "rerun": r }))
        }) {
            output.insert("checks".into(), Value::Array(checks));
        }
        if let Some(sent) = data.get("sentMessage").and_then(Value::as_str)
            && !js_trim(sent).is_empty()
            && utf16_len(sent) <= 4_000
        {
            output.insert("sentMessage".into(), json!(sent));
        }
        let thread = data.get("thread").filter(|t| t.is_object() || t.is_array());
        if let Some(thread_id) = bounded_id(thread.and_then(|t| t.get("threadId"))) {
            let mut compact = Map::new();
            compact.insert("threadId".into(), Value::String(thread_id));
            if reads_thread && !result.failed {
                let thread = thread.expect("thread holds the id");
                let title = thread
                    .get("title")
                    .and_then(Value::as_str)
                    .map(js_trim)
                    .unwrap_or("");
                if !title.is_empty() && utf16_len(title) <= 1024 {
                    compact.insert("title".into(), json!(title));
                }
                if let Some(link) = thread.get("link").and_then(Value::as_str)
                    && utf16_len(link) <= 2048
                {
                    compact.insert("link".into(), json!(link));
                }
            }
            output.insert("thread".into(), Value::Object(compact));
        }
        if let Some(Value::Array(entries)) = data.get("threads") {
            let mut complete = entries.len() <= 100;
            let mut threads = Vec::new();
            if complete {
                for entry in entries {
                    let Some(entry) = entry.as_object() else {
                        complete = false;
                        break;
                    };
                    let thread_id = bounded_id(entry.get("threadId"));
                    let rolled_back =
                        entry.get("status").and_then(Value::as_str) == Some("rolled_back");
                    if thread_id.is_none() && !rolled_back {
                        complete = false;
                        break;
                    }
                    let mut compact = Map::new();
                    if let Some(id) = thread_id {
                        compact.insert("threadId".into(), Value::String(id));
                    }
                    if rolled_back {
                        compact.insert("status".into(), json!("rolled_back"));
                    }
                    threads.push(Value::Object(compact));
                }
            }
            if complete {
                output.insert("threads".into(), Value::Array(threads));
            } else {
                output.remove("threadId");
                output.remove("status");
            }
        }
    }
    let oversized = |o: &Map<String, Value>| json_bytes(&Value::Object(o.clone())) > 8_192;
    if oversized(&output) {
        for key in ["threads", "threadId", "status", "guides", "checks"] {
            output.remove(key);
        }
    }
    if reads_thread && output.contains_key("thread") && oversized(&output) {
        let id = output["thread"]["threadId"].clone();
        output.insert("thread".into(), json!({ "threadId": id }));
    }
    Ok((!output.is_empty()).then_some(Value::Object(output)))
}

fn cap_checkpoint_files(value: &mut Map<String, Value>) {
    let Some(Value::Array(files)) = value.get("files") else {
        return;
    };
    if files.len() <= MAX_WIRE_CHECKPOINT_FILES || value.contains_key("filesTotal") {
        return;
    }
    let (mut additions, mut deletions) = (0.0, 0.0);
    for file in files {
        additions += file["additions"].as_f64().unwrap_or(0.0);
        deletions += file["deletions"].as_f64().unwrap_or(0.0);
    }
    let count = files.len();
    let kept: Vec<Value> = files[..MAX_WIRE_CHECKPOINT_FILES].to_vec();
    value.insert("files".into(), Value::Array(kept));
    value.insert(
        "filesTotal".into(),
        json!({ "count": count, "additions": codec_rs::js::number(additions), "deletions": codec_rs::js::number(deletions) }),
    );
}

pub fn project_checkpoint(mut checkpoint: Value) -> Value {
    if let Some(map) = checkpoint.as_object_mut() {
        cap_checkpoint_files(map);
    }
    checkpoint
}

/// WireProjection.projectContextHandoffForWire.
pub fn project_context_handoff(mut handoff: Value) -> Value {
    if let Some(map) = handoff.as_object_mut() {
        map.remove("history");
        map.remove("delivery");
        map.insert("summaryText".into(), json!(""));
    }
    handoff
}

/// WireProjection.projectTurnItemForWire; `None` sends the call to the original.
pub fn project_turn_item(item: &Value) -> Option<Value> {
    let mut map = item.as_object()?.clone();
    match map.get("type")?.as_str()? {
        "notification" => {
            if map["source"]["kind"].as_str() != Some("command") {
                return Some(item.clone());
            }
            if let Some(detail) = map.get("detail").and_then(Value::as_str) {
                let truncated = truncate_detail(detail, MAX_DETAIL_STRING_BYTES);
                if truncated != detail {
                    map.insert("detail".into(), Value::String(truncated));
                    map.insert("detailTruncated".into(), Value::Bool(true));
                }
            }
        }
        "checkpoint" => cap_checkpoint_files(&mut map),
        "handoff" => {
            map.remove("summary");
        }
        "command_execution" => {
            let failed = command_indicates_failure(&map);
            let output = map.remove("output");
            if failed {
                map.insert("outputIndicatesFailure".into(), Value::Bool(true));
            }
            if output
                .as_ref()
                .and_then(Value::as_str)
                .is_some_and(|o| !js_trim(o).is_empty())
            {
                map.insert("outputOmitted".into(), Value::Bool(true));
            }
        }
        "file_change" => {
            let diff = map.remove("diffStr");
            map.remove("oldStr");
            map.remove("newStr");
            if map.get("status").and_then(Value::as_str) == Some("failed")
                && let Some(diff) = diff
                    .as_ref()
                    .and_then(Value::as_str)
                    .filter(|d| !js_trim(d).is_empty())
            {
                map.insert(
                    "diffStr".into(),
                    Value::String(truncate_detail(diff, MAX_DETAIL_STRING_BYTES)),
                );
            }
        }
        "subagent" => {
            let prompt = map
                .get("prompt")
                .and_then(Value::as_str)
                .map(|p| truncate_detail(p, MAX_DETAIL_STRING_BYTES));
            map.insert("prompt".into(), Value::String(prompt.unwrap_or_default()));
            match map
                .get("progress")
                .and_then(Value::as_str)
                .map(|p| truncate_detail(p, MAX_DETAIL_STRING_BYTES))
            {
                Some(progress) => {
                    map.insert("progress".into(), Value::String(progress));
                }
                None => {
                    map.remove("progress");
                }
            }
            match map.get("result") {
                Some(Value::Null) => {}
                other => {
                    let result = other
                        .and_then(Value::as_str)
                        .map(|r| truncate_detail(r, MAX_DETAIL_STRING_BYTES));
                    map.insert("result".into(), result.map_or(Value::Null, Value::String));
                }
            }
        }
        "dynamic_tool" => {
            let raw = map.remove("output");
            let tool_name = map.get("toolName").and_then(Value::as_str);
            let output = compact_dynamic_tool_output(raw.as_ref(), tool_name).ok()?;
            if let Some(input) = map.get("input") {
                let summary = summarize_dynamic_value(input);
                map.insert("input".into(), summary);
            }
            if let Some(output) = output {
                map.insert("output".into(), output);
            }
            if has_dynamic_value(raw.as_ref()) {
                map.insert("outputOmitted".into(), Value::Bool(true));
            }
        }
        _ => return Some(item.clone()),
    }
    Some(Value::Object(map))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncation_keeps_the_byte_budget() {
        let long = "é".repeat(40_000);
        let out = truncate_detail(&long, MAX_DETAIL_STRING_BYTES);
        assert_eq!(out.len(), MAX_DETAIL_STRING_BYTES - 1);
        assert!(out.ends_with(TRUNCATION_MARKER));
        assert_eq!(truncate_detail(&out, MAX_DETAIL_STRING_BYTES), out);
    }

    #[test]
    fn json_bytes_match_js_stringify() {
        let v = json!({ "a": [1, 2.5, 1e21, null, true], "b": "x\"\n\u{1}é😀" });
        // JSON.stringify: {"a":[1,2.5,1e+21,null,true],"b":"x\"\n\u0001é😀"}
        assert_eq!(json_bytes(&v), 53);
    }

    #[test]
    fn failure_text_reads_as_js_does() {
        assert!(tool_output_indicates_failure(
            "Process exited with exit code 2"
        ));
        assert!(tool_output_indicates_failure("EXIT CODE: 1"));
        assert!(!tool_output_indicates_failure("exit code 0"));
        assert!(tool_output_indicates_failure(
            "bash: foo: command not found"
        ));
    }
}
