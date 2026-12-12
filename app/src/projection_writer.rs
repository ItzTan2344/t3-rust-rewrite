//! `ProjectionStore.apply` in Rust (ADR-044): the writes a committed domain event makes to the
//! `orchestration_v2_projection_*` tables. Nothing serves from it yet (ADR-040);
//! `scripts/check-projection-writer.mjs` applies the same events with the original and compares
//! the tables. Slice 1: the `thread.*` events that upsert the thread row. Slice 2: the four `run.*` events. Slice 3: run attempts and nodes. Slice 4: messages and turn items. Slice 5: subagents.

use rusqlite::Connection;
use serde_json::Value;

use crate::schema::{Fail, schemas};

#[derive(Debug)]
pub enum ApplyError {
    Sqlite(rusqlite::Error),
    Encode(Fail),
    /// Not ported yet: the caller must leave the event to the original.
    Unsupported(String),
}

impl From<rusqlite::Error> for ApplyError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

/// The `thread.*` types the original writes with one upsert of the thread row (all but the two
/// link/visit events, which first rewrite the stored thread).
fn is_thread_upsert(kind: &str) -> bool {
    kind.starts_with("thread.") && !matches!(kind, "thread.pull-request-link-updated" | "thread.visit-recorded")
}

/// Applies a typed domain event (as `schemas().decode("domainEvent", ..)` returns it).
pub fn apply(db: &Connection, event: &Value) -> Result<(), ApplyError> {
    let encoded = schemas().encode("domainEvent", event).map_err(ApplyError::Encode)?;
    let kind = encoded["type"].as_str().unwrap_or_default();
    match kind {
        "run.created" | "run.updated" => apply_run(db, &encoded)?,
        "run.background-work-cancelled" | "run.output-submitted" => apply_run_field(db, kind, &encoded)?,
        "run-attempt.created" | "run-attempt.updated" => apply_attempt(db, &encoded)?,
        "node.updated" => apply_node(db, &encoded)?,
        "subagent.updated" => apply_subagent(db, &encoded)?,
        "message.updated" => apply_message(db, &encoded)?,
        "turn-item.updated" => apply_turn_item(db, &encoded)?,
        _ if is_thread_upsert(kind) => return apply_thread(db, kind, &encoded),
        _ => return Err(ApplyError::Unsupported(kind.to_owned())),
    }
    // Any other event than a thread one bumps the thread's `updated_at` to when it occurred.
    let at = encoded["occurredAt"].as_str();
    db.execute(
        "UPDATE orchestration_v2_projection_threads SET updated_at = ?1, \
         payload_json = json_set(payload_json, '$.updatedAt', ?1) WHERE thread_id = ?2",
        rusqlite::params![at, encoded["threadId"].as_str()],
    )?;
    Ok(())
}

fn apply_thread(db: &Connection, kind: &str, encoded: &Value) -> Result<(), ApplyError> {
    let tx = db.unchecked_transaction()?;
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    let payload_json = payload.to_string();
    let thread_id = encoded["threadId"].as_str().unwrap_or_default();
    let settled_at = text("settledAt");
    if kind == "thread.settled"
        && payload["settledOverride"] == "settled"
        && !payload["worktreePath"].is_null()
        && let Some(settled_at) = &settled_at
    {
        // Queued with the settlement; a re-emitted settlement keeps its settledAt and is skipped.
        tx.execute(
            "INSERT INTO pending_settle_scripts (thread_id, settled_at) \
             SELECT ?1, ?2 WHERE NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_threads \
             WHERE thread_id = ?1 AND json_extract(payload_json, '$.settledAt') = ?2) \
             ON CONFLICT (thread_id) DO UPDATE SET settled_at = excluded.settled_at",
            rusqlite::params![thread_id, settled_at],
        )?;
    }
    tx.execute(
        "INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, \
         provider_instance_id, runtime_mode, interaction_mode, active_provider_thread_id, created_at, updated_at, \
         archived_at, deleted_at, payload_json) VALUES (?1,?2,?3,?4,?4,?5,?6,?7,?8,?9,?10,?11,?12) \
         ON CONFLICT(thread_id) DO UPDATE SET project_id = excluded.project_id, title = excluded.title, \
         default_provider = excluded.default_provider, provider_instance_id = excluded.provider_instance_id, \
         runtime_mode = excluded.runtime_mode, interaction_mode = excluded.interaction_mode, \
         active_provider_thread_id = excluded.active_provider_thread_id, created_at = excluded.created_at, \
         updated_at = excluded.updated_at, archived_at = excluded.archived_at, deleted_at = excluded.deleted_at, \
         payload_json = excluded.payload_json",
        rusqlite::params![
            text("id"), text("projectId"), text("title"), text("providerInstanceId"), text("runtimeMode"),
            text("interactionMode"), text("activeProviderThreadId"), text("createdAt"), text("updatedAt"),
            text("archivedAt"), text("deletedAt"), payload_json,
        ],
    )?;
    if kind == "thread.created" && payload["forkedFrom"]["type"] == "run" {
        tx.execute(
            "UPDATE orchestration_v2_projection_threads SET fork_run_ids_json = (\
             SELECT json_group_array(run_id) FROM orchestration_v2_projection_runs WHERE thread_id = ?1 \
             AND ordinal <= (SELECT ordinal FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND run_id = ?2) \
             AND status <> 'rolled_back') WHERE thread_id = ?3 AND fork_run_ids_json IS NULL",
            rusqlite::params![payload["forkedFrom"]["threadId"].as_str(), payload["forkedFrom"]["runId"].as_str(), thread_id],
        )?;
    }
    tx.commit()?;
    Ok(())
}

/// A run row keeps what only another event sets: the recorded `output`, and the three fields a
/// lifecycle write may carry as absent (`delegatedCompletion`, `restartCancelledBackgroundWork`,
/// `explicitQueue`). Built inside out, as the original nests its fragments.
fn run_payload_expression() -> String {
    let mut expr = "excluded.payload_json".to_owned();
    for path in ["$.delegatedCompletion", "$.restartCancelledBackgroundWork", "$.explicitQueue"] {
        expr = format!(
            "CASE WHEN json_type(excluded.payload_json, '{path}') IS NULL \
             AND json_type(orchestration_v2_projection_runs.payload_json, '{path}') IS NOT NULL \
             THEN json_set({expr}, '{path}', orchestration_v2_projection_runs.payload_json -> '{path}') ELSE {expr} END"
        );
    }
    format!(
        "CASE WHEN json_type(orchestration_v2_projection_runs.payload_json, '$.output') IS NOT NULL \
         THEN json_set({expr}, '$.output', json_extract(orchestration_v2_projection_runs.payload_json, '$.output')) \
         ELSE {expr} END"
    )
}

fn apply_run(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    let sql = format!(
        "INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, provider_instance_id, \
         provider_thread_id, status, requested_at, completed_at, payload_json) VALUES (?1,?2,?3,?4,?4,?5,?6,?7,?8,?9) \
         ON CONFLICT(run_id) DO UPDATE SET thread_id = excluded.thread_id, ordinal = excluded.ordinal, \
         provider = excluded.provider, provider_instance_id = excluded.provider_instance_id, \
         provider_thread_id = excluded.provider_thread_id, status = excluded.status, \
         requested_at = excluded.requested_at, completed_at = excluded.completed_at, payload_json = {}",
        run_payload_expression()
    );
    db.execute(
        &sql,
        rusqlite::params![
            text("id"), text("threadId"), payload["ordinal"].as_i64(), text("providerInstanceId"),
            text("providerThreadId"), text("status"), text("requestedAt"), text("completedAt"), payload.to_string(),
        ],
    )?;
    Ok(())
}

/// The two events that change one field of a stored run, so a concurrent lifecycle write is not
/// regressed. The original fails the event when the field does not encode (absent).
fn apply_run_field(db: &Connection, kind: &str, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let (field, path) = if kind == "run.output-submitted" {
        ("output", "$.output")
    } else {
        ("restartCancelledBackgroundWork", "$.restartCancelledBackgroundWork")
    };
    let Some(value) = payload.get(field) else {
        return Err(ApplyError::Unsupported(format!("{kind} without {field}")));
    };
    db.execute(
        &format!(
            "UPDATE orchestration_v2_projection_runs SET payload_json = json_set(payload_json, '{path}', json(?1)) \
             WHERE run_id = ?2 AND thread_id = ?3"
        ),
        rusqlite::params![value.to_string(), payload["runId"].as_str(), encoded["threadId"].as_str()],
    )?;
    Ok(())
}

/// `subagent.updated`: the subagent row. The delivery state is kept when the new write has none,
/// and so is a recorded `completionDelivery` the new payload lacks (a status update must not
/// erase what the delivery path recorded).
fn apply_subagent(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    db.execute(
        "INSERT INTO orchestration_v2_projection_subagents (subagent_id, thread_id, run_id, parent_node_id, provider, driver, \
         provider_instance_id, provider_thread_id, child_thread_id, origin, status, started_at, completed_at, updated_at, \
         completion_delivery_state, payload_json) VALUES (?1,?2,?3,?4,?5,?6,?5,?7,?8,?9,?10,?11,?12,?13,?14,?15) \
         ON CONFLICT(subagent_id) DO UPDATE SET thread_id = excluded.thread_id, run_id = excluded.run_id, \
         parent_node_id = excluded.parent_node_id, provider = excluded.provider, driver = excluded.driver, \
         provider_instance_id = excluded.provider_instance_id, provider_thread_id = excluded.provider_thread_id, \
         child_thread_id = excluded.child_thread_id, origin = excluded.origin, status = excluded.status, \
         started_at = excluded.started_at, completed_at = excluded.completed_at, updated_at = excluded.updated_at, \
         completion_delivery_state = COALESCE(excluded.completion_delivery_state, \
           orchestration_v2_projection_subagents.completion_delivery_state), \
         payload_json = CASE WHEN json_type(excluded.payload_json, '$.completionDelivery') IS NULL \
           AND json_type(orchestration_v2_projection_subagents.payload_json, '$.completionDelivery') IS NOT NULL \
           THEN json_set(excluded.payload_json, '$.completionDelivery', \
             json_extract(orchestration_v2_projection_subagents.payload_json, '$.completionDelivery')) \
           ELSE excluded.payload_json END",
        rusqlite::params![
            text("id"), text("threadId"), text("runId"), text("parentNodeId"), text("providerInstanceId"), text("driver"),
            text("providerThreadId"), text("childThreadId"), text("origin"), text("status"), text("startedAt"),
            text("completedAt"), text("updatedAt"), payload["completionDelivery"]["state"].as_str(), payload.to_string(),
        ],
    )?;
    Ok(())
}

/// `run-attempt.created` and `.updated`: the attempt row, replaced whole.
fn apply_attempt(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    db.execute(
        "INSERT INTO orchestration_v2_projection_run_attempts (attempt_id, thread_id, run_id, attempt_ordinal, \
         root_node_id, provider, provider_instance_id, provider_thread_id, provider_turn_id, status, payload_json) \
         VALUES (?1,?2,?3,?4,?5,?6,?6,?7,?8,?9,?10) ON CONFLICT(attempt_id) DO UPDATE SET thread_id = excluded.thread_id, \
         run_id = excluded.run_id, attempt_ordinal = excluded.attempt_ordinal, root_node_id = excluded.root_node_id, \
         provider = excluded.provider, provider_instance_id = excluded.provider_instance_id, \
         provider_thread_id = excluded.provider_thread_id, provider_turn_id = excluded.provider_turn_id, \
         status = excluded.status, payload_json = excluded.payload_json",
        rusqlite::params![
            text("id"), encoded["threadId"].as_str(), text("runId"), payload["attemptOrdinal"].as_i64(),
            text("rootNodeId"), text("providerInstanceId"), text("providerThreadId"), text("providerTurnId"),
            text("status"), payload.to_string(),
        ],
    )?;
    Ok(())
}

/// `node.updated`: the node row, replaced whole. (The original also caches the payload for the
/// provider batch's later reads; that cache is process state and is not ported.)
fn apply_node(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    db.execute(
        "INSERT INTO orchestration_v2_projection_nodes (node_id, thread_id, run_id, parent_node_id, root_node_id, kind, \
         status, provider_thread_id, provider_turn_id, started_at, completed_at, payload_json) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(node_id) DO UPDATE SET thread_id = excluded.thread_id, \
         run_id = excluded.run_id, parent_node_id = excluded.parent_node_id, root_node_id = excluded.root_node_id, \
         kind = excluded.kind, status = excluded.status, provider_thread_id = excluded.provider_thread_id, \
         provider_turn_id = excluded.provider_turn_id, started_at = excluded.started_at, \
         completed_at = excluded.completed_at, payload_json = excluded.payload_json",
        rusqlite::params![
            text("id"), text("threadId"), text("runId"), text("parentNodeId"), text("rootNodeId"), text("kind"),
            text("status"), text("providerThreadId"), text("providerTurnId"), text("startedAt"), text("completedAt"),
            payload.to_string(),
        ],
    )?;
    Ok(())
}

/// JS `\s` (the regex below is JS's, so its whitespace set is too: Rust's differs at U+0085 and U+FEFF).
const JS_SPACE: &str = r"\t\n\x0B\x0C\r \u{a0}\u{1680}\u{2000}-\u{200a}\u{2028}\u{2029}\u{202f}\u{205f}\u{3000}\u{feff}";

/// `MARKDOWN_LINK` of `messageSearchIndex.ts`, with `\S` and `\s` spelled out.
static MARKDOWN_LINK: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
    let s = JS_SPACE;
    regex::Regex::new(&format!(
        r#"(!?\[)((?:[^\[\]\n]|\[[^\[\]\n]*\])*)(\]\((?:<(?:\\.|[^<>\\\n])*>|(?:\\[^{s}]|[^()\\{s}]|\([^(){s}]*\))*)(?:[{s}]+(?:"[^"\n]*"|'[^'\n]*'|\((?:\\.|[^()\\\n])*\)))?[ \t]*\))"#
    ))
    .unwrap()
});
static LABEL_ESCAPE: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"\\([\\*_~&])|&#9(1|3);").unwrap());

/// `readableSearchText`: the message text as it reads (a markdown link whose label has escapes
/// shows the label), or None when that is the stored text. Text with an assistant-quote citation
/// needs the citation parser, which is not ported: the caller leaves that event to the original.
fn readable_search_text(text: &str) -> Result<Option<String>, ApplyError> {
    if text.contains("t3-citation:") {
        return Err(ApplyError::Unsupported("message with a citation link".into()));
    }
    let readable = MARKDOWN_LINK.replace_all(text, |caps: &regex::Captures| {
        let label = &caps[2];
        let decoded = LABEL_ESCAPE.replace_all(label, |m: &regex::Captures| {
            m.get(1).map_or_else(|| if &m[2] == "1" { "[".to_owned() } else { "]".to_owned() }, |e| e.as_str().to_owned())
        });
        if decoded == label { caps[0].to_owned() } else { decoded.into_owned() }
    });
    Ok((readable != text).then(|| readable.into_owned()))
}

fn apply_message(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    let search = readable_search_text(payload["text"].as_str().unwrap_or_default())?;
    db.execute(
        "INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, run_id, node_id, role, streaming, \
         created_at, updated_at, payload_json, search_text) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) \
         ON CONFLICT(message_id) DO UPDATE SET thread_id = excluded.thread_id, run_id = excluded.run_id, \
         node_id = excluded.node_id, role = excluded.role, streaming = excluded.streaming, \
         created_at = excluded.created_at, updated_at = excluded.updated_at, payload_json = excluded.payload_json, \
         search_text = excluded.search_text",
        rusqlite::params![
            text("id"), text("threadId"), text("runId"), text("nodeId"), text("role"),
            i64::from(payload["streaming"] == true), text("createdAt"), text("updatedAt"), payload.to_string(), search,
        ],
    )?;
    Ok(())
}

/// A dynamic tool's output the client renders inline. The original tests the payload text in its
/// own key order; Rust writes keys sorted, and the part after the first `"toolName":"` can differ
/// between the two, so a payload where that decides the answer is left to the original.
fn is_inline_work_output(json: &str) -> Result<bool, ApplyError> {
    static ANY: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r#"(?i)htmlRender|t3McpApp|"viewedImagePath"|sentMessage"#).unwrap());
    static TOOL_TAIL: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r#"(?is)(?:delegate.task|send.to.user)""#).unwrap());
    if ANY.is_match(json) {
        return Ok(true);
    }
    if TOOL_TAIL.is_match(json) && json.to_lowercase().contains(r#""toolname":""#) {
        return Err(ApplyError::Unsupported("tool name and inline tool in one payload".into()));
    }
    Ok(false)
}

fn apply_turn_item(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let payload = &encoded["payload"];
    let text = |k: &str| payload[k].as_str().map(str::to_owned);
    let payload_json = payload.to_string();
    let inline = payload["type"] == "dynamic_tool" && is_inline_work_output(&payload_json)?;
    db.execute(
        "INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, node_id, provider_thread_id, \
         provider_turn_id, parent_item_id, ordinal, type, status, updated_at, payload_json, inline_work_output) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) ON CONFLICT(turn_item_id) DO UPDATE SET \
         thread_id = excluded.thread_id, run_id = excluded.run_id, node_id = excluded.node_id, \
         provider_thread_id = excluded.provider_thread_id, provider_turn_id = excluded.provider_turn_id, \
         parent_item_id = excluded.parent_item_id, ordinal = excluded.ordinal, type = excluded.type, \
         status = excluded.status, updated_at = excluded.updated_at, payload_json = excluded.payload_json, \
         inline_work_output = excluded.inline_work_output",
        rusqlite::params![
            text("id"), text("threadId"), text("runId"), text("nodeId"), text("providerThreadId"), text("providerTurnId"),
            text("parentItemId"), payload["ordinal"].as_i64(), text("type"), text("status"), text("updatedAt"),
            payload_json, i64::from(inline),
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};

    fn rows(db: &Connection, query: &str) -> Vec<Value> {
        let mut statement = db.prepare(query).unwrap();
        let names: Vec<String> = statement.column_names().map(str::to_owned).collect();
        statement
            .query_map([], |row| {
                let mut out = Map::new();
                for (i, name) in names.iter().enumerate() {
                    out.insert(
                        name.clone(),
                        match row.get::<_, rusqlite::types::Value>(i)? {
                            rusqlite::types::Value::Null | rusqlite::types::Value::Blob(_) => Value::Null,
                            rusqlite::types::Value::Integer(n) => Value::from(n),
                            rusqlite::types::Value::Real(f) => Value::from(f),
                            rusqlite::types::Value::Text(t) => Value::String(t),
                        },
                    );
                }
                Ok(Value::Object(out))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn same(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
            (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(v, w)| same(v, w)),
            (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w))),
            _ => a == b,
        }
    }

    /// Which sampled events Rust decodes, encodes and has ported.
    #[test]
    #[ignore = "needs T3_PROJ_IN and T3_PROJ_OUT from scripts/check-projection-writer.mjs"]
    fn projection_supported_events() {
        let events: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(std::env::var("T3_PROJ_IN").unwrap()).unwrap()).unwrap();
        let db = crate::persistence::open_writer(&std::env::temp_dir().join(format!("t3-proj-probe-{}.sqlite", std::process::id()))).unwrap();
        let keep: Vec<usize> = (0..events.len())
            .filter(|i| {
                schemas()
                    .decode_json("domainEvent", &events[*i].to_string())
                    .ok()
                    // Applied to a scratch database. Only an event Rust cannot handle is left out: a
                    // write that fails is kept, so that if the original accepts it the check fails.
                    .is_some_and(|typed| !matches!(apply(&db, &typed), Err(ApplyError::Unsupported(_) | ApplyError::Encode(_))))
            })
            .collect();
        std::fs::write(std::env::var("T3_PROJ_OUT").unwrap(), serde_json::to_string(&keep).unwrap()).unwrap();
    }

    /// Run by `scripts/check-projection-writer.mjs`: the original's tables after the same events.
    #[test]
    #[ignore = "needs T3_PROJ_ORACLE from scripts/check-projection-writer.mjs"]
    fn projection_writer_matches_original() {
        let oracle: Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("T3_PROJ_ORACLE").unwrap()).unwrap()).unwrap();
        let dir = std::env::temp_dir().join(format!("t3-proj-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = crate::persistence::open_writer(&dir.join("statev2.sqlite")).unwrap();
        let queries = [
            ("threads", "SELECT * FROM orchestration_v2_projection_threads ORDER BY thread_id"),
            ("settle", "SELECT * FROM pending_settle_scripts ORDER BY thread_id"),
            ("runs", "SELECT * FROM orchestration_v2_projection_runs ORDER BY run_id"),
            ("attempts", "SELECT * FROM orchestration_v2_projection_run_attempts ORDER BY attempt_id"),
            ("nodes", "SELECT * FROM orchestration_v2_projection_nodes ORDER BY node_id"),
            ("subagents", "SELECT * FROM orchestration_v2_projection_subagents ORDER BY subagent_id"),
            ("messages", "SELECT * FROM orchestration_v2_projection_messages ORDER BY message_id"),
            ("items", "SELECT * FROM orchestration_v2_projection_turn_items ORDER BY turn_item_id"),
        ];
        let mut failures = Vec::new();
        let mut total = 0;
        let compare = |name: &str, step: usize, mine: &[Value], want: &[Value], failures: &mut Vec<String>| {
            if mine.len() != want.len() {
                failures.push(format!("step {step} {name}: {} rows, the original has {}", mine.len(), want.len()));
            }
            for (m, w) in mine.iter().zip(want) {
                for (key, expected) in w.as_object().unwrap() {
                    let got = &m[key];
                    let equal = if key.ends_with("_json") {
                        match (got.as_str(), expected.as_str()) {
                            (Some(g), Some(e)) => same(&serde_json::from_str(g).unwrap_or(Value::Null), &serde_json::from_str(e).unwrap_or(Value::Null)),
                            _ => got == expected,
                        }
                    } else {
                        same(got, expected)
                    };
                    if !equal {
                        failures.push(format!("step {step} {name} {} {key}: rust {got} vs original {expected}", w.get("thread_id").unwrap_or(&json!(null))));
                    }
                }
            }
        };
        let events = oracle["events"].as_array().unwrap();
        let steps = oracle["steps"].as_array().unwrap();
        for (step, (event, want)) in events.iter().zip(steps).enumerate() {
            let typed = schemas().decode_json("domainEvent", &event.to_string()).expect("the filter kept decodable events");
            apply(&db, &typed).expect("apply");
            for (name, query) in queries {
                let theirs = want[name].as_array().unwrap();
                total += theirs.len();
                compare(name, step, &rows(&db, query), theirs, &mut failures);
            }
        }
        for f in failures.iter().take(15) {
            eprintln!("{f}");
        }
        eprintln!("{} events, {total} rows compared", events.len());
        assert!(failures.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
