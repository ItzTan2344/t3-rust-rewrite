//! `ProjectionStore.apply` in Rust (ADR-044): the writes a committed domain event makes to the
//! `orchestration_v2_projection_*` tables. Nothing serves from it yet (ADR-040);
//! `scripts/check-projection-writer.mjs` applies the same events with the original and compares
//! the tables. Slice 1: the `thread.*` events that upsert the thread row. Slice 2: the four `run.*` events. Slice 3: run attempts and nodes. Slice 4: messages and turn items. Slice 5: subagents. Slice 6: provider sessions, threads and turns, runtime requests, plans, checkpoints, context handoffs and transfers.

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
/// link/visit events, which first rewrite the stored thread: `apply_stored_thread_rewrite`).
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
        "provider-thread.updated" => apply_provider_thread(db, &encoded)?,
        "provider-turn.updated" => apply_provider_turn(db, &encoded)?,
        "provider-session.attached" | "provider-session.updated" => apply_provider_session(db, kind, &encoded)?,
        "provider-session.detached" => {
            db.execute(
                "DELETE FROM orchestration_v2_projection_provider_session_bindings WHERE provider_session_id = ?1 AND thread_id = ?2",
                rusqlite::params![encoded["payload"]["providerSessionId"].as_str(), encoded["threadId"].as_str()],
            )?;
        }
        "checkpoint.rollback-requested" => {}
        "runtime-request.updated" | "plan.updated" | "checkpoint-scope.created" | "checkpoint.captured"
        | "context-handoff.updated" | "context-transfer.created" | "context-transfer.updated" => apply_plain(db, kind, &encoded)?,
        "message.updated" => apply_message(db, &encoded)?,
        "turn-item.updated" => apply_turn_item(db, &encoded)?,
        "thread.visit-recorded" | "thread.pull-request-link-updated" => return apply_stored_thread_rewrite(db, kind, &encoded),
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
    let tx = crate::persistence::Scope::new(db)?;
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

use rusqlite::types::Value as Sql;

fn sql_text(v: &Value) -> Sql {
    v.as_str().map_or(Sql::Null, |t| Sql::Text(t.to_owned()))
}

fn sql_int(v: &Value) -> Sql {
    v.as_i64().map_or(Sql::Null, Sql::Integer)
}

/// `INSERT ... ON CONFLICT(pk) DO UPDATE SET <every other column> = excluded.<it>`: the shape of
/// every whole-row projection write. `cols[0]` is the key.
fn upsert(db: &Connection, table: &str, cols: Vec<(&str, Sql)>) -> rusqlite::Result<()> {
    let names: Vec<&str> = cols.iter().map(|(n, _)| *n).collect();
    let marks: Vec<String> = (1..=cols.len()).map(|i| format!("?{i}")).collect();
    let sets: Vec<String> = names[1..].iter().map(|n| format!("{n} = excluded.{n}")).collect();
    db.execute(
        &format!(
            "INSERT INTO {table} ({}) VALUES ({}) ON CONFLICT({}) DO UPDATE SET {}",
            names.join(", "),
            marks.join(", "),
            names[0],
            sets.join(", ")
        ),
        rusqlite::params_from_iter(cols.into_iter().map(|(_, v)| v)),
    )?;
    Ok(())
}

/// The families that are one whole-row upsert of the encoded payload.
fn apply_plain(db: &Connection, kind: &str, encoded: &Value) -> Result<(), ApplyError> {
    let p = &encoded["payload"];
    let thread = sql_text(&encoded["threadId"]);
    let payload = Sql::Text(p.to_string());
    let flag = |v: &Value| Sql::Integer(i64::from(*v == true));
    let (table, cols): (&str, Vec<(&str, Sql)>) = match kind {
        "runtime-request.updated" => (
            "orchestration_v2_projection_runtime_requests",
            vec![
                ("runtime_request_id", sql_text(&p["id"])), ("thread_id", thread), ("node_id", sql_text(&p["nodeId"])),
                ("provider_turn_id", sql_text(&p["providerTurnId"])), ("kind", sql_text(&p["kind"])),
                ("status", sql_text(&p["status"])), ("created_at", sql_text(&p["createdAt"])),
                ("resolved_at", sql_text(&p["resolvedAt"])), ("payload_json", payload),
            ],
        ),
        "plan.updated" => (
            "orchestration_v2_projection_plans",
            vec![
                ("plan_id", sql_text(&p["id"])), ("thread_id", sql_text(&p["threadId"])), ("run_id", sql_text(&p["runId"])),
                ("node_id", sql_text(&p["nodeId"])), ("kind", sql_text(&p["kind"])), ("status", sql_text(&p["status"])),
                ("payload_json", payload),
            ],
        ),
        "checkpoint-scope.created" => (
            "orchestration_v2_projection_checkpoint_scopes",
            vec![
                ("scope_id", sql_text(&p["id"])), ("thread_id", sql_text(&p["threadId"])), ("run_id", sql_text(&p["runId"])),
                ("node_id", sql_text(&p["nodeId"])), ("provider_thread_id", sql_text(&p["providerThreadId"])),
                ("kind", sql_text(&p["kind"])), ("ordinal_within_parent", sql_int(&p["ordinalWithinParent"])),
                ("advances_app_run_count", flag(&p["advancesAppRunCount"])), ("created_at", sql_text(&p["createdAt"])),
                ("payload_json", payload),
            ],
        ),
        "checkpoint.captured" => (
            "orchestration_v2_projection_checkpoints",
            vec![
                ("checkpoint_id", sql_text(&p["id"])), ("thread_id", sql_text(&p["threadId"])), ("scope_id", sql_text(&p["scopeId"])),
                ("run_id", sql_text(&p["runId"])), ("node_id", sql_text(&p["nodeId"])),
                ("ordinal_within_scope", sql_int(&p["ordinalWithinScope"])), ("app_run_ordinal", sql_int(&p["appRunOrdinal"])),
                ("status", sql_text(&p["status"])), ("captured_at", sql_text(&p["capturedAt"])), ("payload_json", payload),
            ],
        ),
        "context-handoff.updated" => (
            "orchestration_v2_projection_context_handoffs",
            vec![
                ("context_handoff_id", sql_text(&p["id"])), ("thread_id", sql_text(&p["threadId"])),
                ("target_run_id", sql_text(&p["targetRunId"])), ("to_provider_thread_id", sql_text(&p["toProviderThreadId"])),
                ("strategy", sql_text(&p["strategy"])), ("status", sql_text(&p["status"])),
                ("updated_at", sql_text(&p["updatedAt"])), ("payload_json", payload),
            ],
        ),
        _ => (
            "orchestration_v2_projection_context_transfers",
            vec![
                ("context_transfer_id", sql_text(&p["id"])), ("source_thread_id", sql_text(&p["sourceThreadId"])),
                ("target_thread_id", sql_text(&p["targetThreadId"])), ("target_run_id", sql_text(&p["targetRunId"])),
                ("type", sql_text(&p["type"])), ("status", sql_text(&p["status"])),
                ("updated_at", sql_text(&p["updatedAt"])), ("payload_json", payload),
            ],
        ),
    };
    upsert(db, table, cols)?;
    Ok(())
}

/// `provider-session.attached` and `.updated` upsert the session; `attached` also binds it to the
/// thread (kept if already there).
fn apply_provider_session(db: &Connection, kind: &str, encoded: &Value) -> Result<(), ApplyError> {
    let p = &encoded["payload"];
    upsert(
        db,
        "orchestration_v2_projection_provider_sessions",
        vec![
            ("provider_session_id", sql_text(&p["id"])), ("thread_id", sql_text(&encoded["threadId"])),
            ("provider", sql_text(&p["providerInstanceId"])), ("driver", sql_text(&p["driver"])),
            ("provider_instance_id", sql_text(&p["providerInstanceId"])), ("status", sql_text(&p["status"])),
            ("updated_at", sql_text(&p["updatedAt"])), ("payload_json", Sql::Text(p.to_string())),
        ],
    )?;
    if kind == "provider-session.attached" {
        db.execute(
            "INSERT OR IGNORE INTO orchestration_v2_projection_provider_session_bindings (provider_session_id, thread_id) VALUES (?1, ?2)",
            rusqlite::params![p["id"].as_str(), encoded["threadId"].as_str()],
        )?;
    }
    Ok(())
}

/// A provider turn keeps the stored token usage when the new write has none.
fn apply_provider_turn(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let mut p = encoded["payload"].clone();
    if p.get("tokenUsage").is_none() {
        let stored: Option<String> = db
            .query_row(
                "SELECT payload_json FROM orchestration_v2_projection_provider_turns WHERE provider_turn_id = ?1 LIMIT 1",
                [p["id"].as_str()],
                |r| r.get(0),
            )
            .ok();
        if let Some(usage) = stored.and_then(|t| serde_json::from_str::<Value>(&t).ok()).and_then(|v| v.get("tokenUsage").cloned()) {
            p["tokenUsage"] = usage;
        }
    }
    upsert(
        db,
        "orchestration_v2_projection_provider_turns",
        vec![
            ("provider_turn_id", sql_text(&p["id"])), ("thread_id", sql_text(&encoded["threadId"])),
            ("provider_thread_id", sql_text(&p["providerThreadId"])), ("node_id", sql_text(&p["nodeId"])),
            ("run_attempt_id", sql_text(&p["runAttemptId"])), ("ordinal", sql_int(&p["ordinal"])),
            ("status", sql_text(&p["status"])), ("started_at", sql_text(&p["startedAt"])),
            ("completed_at", sql_text(&p["completedAt"])), ("payload_json", Sql::Text(p.to_string())),
        ],
    )?;
    Ok(())
}

/// A provider thread row, then the app thread's pointer to it. A background task the adapter
/// resent without a run keeps the run it first appeared under (else the event's run).
fn apply_provider_thread(db: &Connection, encoded: &Value) -> Result<(), ApplyError> {
    let mut p = encoded["payload"].clone();
    let lacks_run = |t: &Value| t.get("runId").is_none();
    if p["pendingBackgroundTasks"].as_array().is_some_and(|tasks| tasks.iter().any(lacks_run)) {
        let stored: Option<String> = db
            .query_row(
                "SELECT payload_json FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ?1 LIMIT 1",
                [p["id"].as_str()],
                |r| r.get(0),
            )
            .ok();
        let known: std::collections::HashMap<String, Option<String>> = stored
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .and_then(|v| v["pendingBackgroundTasks"].as_array().cloned())
            .unwrap_or_default()
            .iter()
            .filter_map(|t| Some((t["taskId"].as_str()?.to_owned(), t["runId"].as_str().map(str::to_owned))))
            .collect();
        let event_run = encoded["runId"].as_str().map(str::to_owned);
        for task in p["pendingBackgroundTasks"].as_array_mut().into_iter().flatten() {
            if !lacks_run(task) {
                continue;
            }
            let id = task["taskId"].as_str().unwrap_or_default().to_owned();
            let owner = known.get(&id).cloned().unwrap_or_else(|| event_run.clone());
            if let Some(owner) = owner {
                task["runId"] = Value::String(owner);
            }
        }
    }
    upsert(
        db,
        "orchestration_v2_projection_provider_threads",
        vec![
            ("provider_thread_id", sql_text(&p["id"])), ("thread_id", sql_text(&p["appThreadId"])),
            ("owner_node_id", sql_text(&p["ownerNodeId"])), ("provider", sql_text(&p["providerInstanceId"])),
            ("driver", sql_text(&p["driver"])), ("provider_instance_id", sql_text(&p["providerInstanceId"])),
            ("provider_session_id", sql_text(&p["providerSessionId"])), ("status", sql_text(&p["status"])),
            ("first_run_ordinal", sql_int(&p["firstRunOrdinal"])), ("last_run_ordinal", sql_int(&p["lastRunOrdinal"])),
            ("updated_at", sql_text(&p["updatedAt"])), ("payload_json", Sql::Text(p.to_string())),
        ],
    )?;
    let is_null = |k: &str| p.get(k).is_some_and(Value::is_null);
    let placeholder = p["status"] == "not_loaded" && is_null("firstRunOrdinal") && is_null("nativeThreadRef") && is_null("providerSessionId");
    if let Some(app_thread) = p["appThreadId"].as_str().filter(|_| !placeholder) {
        let stored: Option<String> = db
            .query_row(
                "SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?1 LIMIT 1",
                [app_thread],
                |r| r.get(0),
            )
            .ok();
        if let Some(mut thread) = stored.and_then(|t| serde_json::from_str::<Value>(&t).ok()) {
            thread["activeProviderThreadId"] = p["id"].clone();
            thread["updatedAt"] = p["updatedAt"].clone();
            db.execute(
                "UPDATE orchestration_v2_projection_threads SET active_provider_thread_id = ?1, updated_at = ?2, payload_json = ?3 WHERE thread_id = ?4",
                rusqlite::params![p["id"].as_str(), p["updatedAt"].as_str(), thread.to_string(), app_thread],
            )?;
        }
    }
    Ok(())
}

/// `canonicalPathSegment` of `packages/shared/src/git.ts`: decode, lower, encode (in lower-case hex, so the original's last lowering is already done).
fn canonical_path_segment(segment: &str) -> String {
    let decoded = percent_decode(segment);
    match decoded {
        Some(text) => {
            let mut out = String::new();
            for b in text.to_lowercase().bytes() {
                // encodeURIComponent leaves these alone.
                if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
                    out.push(b as char);
                } else {
                    out.push_str(&format!("%{b:02x}"));
                }
            }
            out
        }
        None => segment.to_lowercase(),
    }
}

/// `decodeURIComponent`: None where it throws (a bad escape or invalid UTF-8).
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = text.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok().filter(|_| hex.bytes().all(|b| b.is_ascii_hexdigit()))?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// `registry.canonicalRepositoryKey` for the four hosts that rewrite a key (Azure DevOps, Bitbucket,
/// GitLab, TanStack Source), after `canonicalKeyPath`. Others keep the key as it is.
fn canonical_repository_key(written: &str) -> String {
    use regex::Regex;
    use std::sync::LazyLock;
    static AZURE: LazyLock<[(Regex, &str); 3]> = LazyLock::new(|| {
        [
            (Regex::new(r"^(?:ssh\.dev\.azure\.com|vs-ssh\.visualstudio\.com)/v3/([^/]+)/([^/]+)/([^/]+)$").unwrap(), "dev.azure.com/$1/$2/_git/$3"),
            (Regex::new(r"^([^./]+)\.visualstudio\.com/(?:defaultcollection/)?((?:[^/]+/)?_git/[^/]+)$").unwrap(), "dev.azure.com/$1/$2"),
            (Regex::new(r"^(dev\.azure\.com/[^/]+)/(?:defaultcollection/)?_git/([^/]+)$").unwrap(), "$1/$2/_git/$2"),
        ]
    });
    static BITBUCKET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(?:alt)?ssh\.bitbucket\.org/([^/]+/[^/]+)$").unwrap());
    static GITLAB: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^altssh\.gitlab\.com/([^\n\r\u{2028}\u{2029}]+)$").unwrap());
    static OWNER_MARK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^(?:@|%40)").unwrap());
    static PRIVATE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\.private$").unwrap());
    let key = match written.split_once('/') {
        None => written.to_owned(),
        Some((host, path)) => format!("{host}/{}", path.split('/').map(canonical_path_segment).collect::<Vec<_>>().join("/")),
    };
    let mut azure = key.clone();
    for (re, to) in AZURE.iter() {
        azure = re.replace(&azure, *to).into_owned();
    }
    if azure.starts_with("dev.azure.com/") {
        return azure;
    }
    if let Some(c) = BITBUCKET.captures(&key) {
        return format!("bitbucket.org/{}", &c[1]);
    }
    if let Some(c) = GITLAB.captures(&key) {
        return format!("gitlab.com/{}", &c[1]);
    }
    if let Some(rest) = key.strip_prefix("source.tanstack.com/") {
        let repo = PRIVATE.replace(&OWNER_MARK.replace(rest, ""), "").into_owned();
        return format!("source.tanstack.com/{repo}");
    }
    key
}

/// `threadPullRequestKeyOf`, or None when it depends on a host's URL parser: a link whose URL is
/// an http(s) address other than github.com may be claimed by a host that adds an authority to the
/// key, and that parser is not ported.
pub(crate) fn pull_request_key(link: &Value) -> Option<String> {
    let (host, repository) = pull_request_repository(link)?;
    Some(format!("{host}/{repository}#{}", link["number"]))
}

/// The host and repository of `normalizeThreadPullRequestKey`, under `pull_request_key`'s limits.
pub(crate) fn pull_request_repository(link: &Value) -> Option<(String, String)> {
    let url = link["url"].as_str().unwrap_or_default();
    if let Some(rest) = url.strip_prefix("https://").or_else(|| url.strip_prefix("http://")) {
        let host = rest.split(['/', '?', '#']).next().unwrap_or_default().to_lowercase();
        if host != "github.com" {
            return None;
        }
    }
    let host = link["host"].as_str()?.trim().to_lowercase();
    let repository = link["repository"].as_str()?.trim().to_lowercase();
    let canonical = canonical_repository_key(&format!("{host}/{repository}"));
    let (host, repository) = canonical.split_once('/')?;
    Some((host.to_owned(), repository.to_owned()))
}

/// `thread.visit-recorded` and `thread.pull-request-link-updated`: read the stored thread, change
/// one thing on it, and write it as the plain thread event the original rewrites them to.
fn apply_stored_thread_rewrite(db: &Connection, kind: &str, encoded: &Value) -> Result<(), ApplyError> {
    let thread_id = encoded["threadId"].as_str().unwrap_or_default();
    let stored: Option<String> = db
        .query_row("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?1", [thread_id], |r| r.get(0))
        .ok();
    // The original decodes the stored thread (filling the schema's defaults) and encodes it again.
    let stored: Value = stored
        .and_then(|t| serde_json::from_str(&t).ok())
        .ok_or_else(|| ApplyError::Unsupported("thread not stored".into()))?;
    let mut thread = schemas()
        .decode("thread", &stored)
        .and_then(|typed| schemas().encode("thread", &typed))
        .map_err(|_| ApplyError::Unsupported("stored thread does not round-trip".into()))?;
    let payload = &encoded["payload"];
    let next_kind = if kind == "thread.visit-recorded" {
        thread["lastVisitedAt"] = payload["lastVisitedAt"].clone();
        // applyOrchestrationV2ThreadVisit: a visit without `opens` keeps the stored ones.
        if let Some(opens) = payload.get("opens") {
            thread["opens"] = opens.clone();
        }
        "thread.visited"
    } else {
        let links: Vec<Value> = match thread.get("pullRequests") {
            Some(Value::Array(links)) => links.clone(),
            // An older payload stored one link; its key needs the legacy host rules.
            _ if thread.get("linkedPullRequest").is_some_and(|l| !l.is_null()) => {
                return Err(ApplyError::Unsupported("thread with only a legacy linked pull request".into()));
            }
            _ => Vec::new(),
        };
        let updated_key = pull_request_key(payload).ok_or_else(|| ApplyError::Unsupported("pull request link of another host".into()))?;
        let mut replaced = false;
        let mut next = Vec::with_capacity(links.len());
        for link in links {
            let key = pull_request_key(&link).ok_or_else(|| ApplyError::Unsupported("pull request link of another host".into()))?;
            if key != updated_key {
                next.push(link);
            } else if !replaced {
                replaced = true;
                next.push(payload.clone());
            }
        }
        thread["pullRequests"] = Value::Array(next);
        "thread.pull-request-synced"
    };
    apply_thread(db, next_kind, &serde_json::json!({ "type": next_kind, "threadId": thread_id, "payload": thread }))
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
            ("provider_sessions", "SELECT * FROM orchestration_v2_projection_provider_sessions ORDER BY provider_session_id"),
            ("provider_session_bindings", "SELECT * FROM orchestration_v2_projection_provider_session_bindings ORDER BY provider_session_id, thread_id"),
            ("provider_threads", "SELECT * FROM orchestration_v2_projection_provider_threads ORDER BY provider_thread_id"),
            ("provider_turns", "SELECT * FROM orchestration_v2_projection_provider_turns ORDER BY provider_turn_id"),
            ("runtime_requests", "SELECT * FROM orchestration_v2_projection_runtime_requests ORDER BY runtime_request_id"),
            ("plans", "SELECT * FROM orchestration_v2_projection_plans ORDER BY plan_id"),
            ("checkpoint_scopes", "SELECT * FROM orchestration_v2_projection_checkpoint_scopes ORDER BY scope_id"),
            ("checkpoints", "SELECT * FROM orchestration_v2_projection_checkpoints ORDER BY checkpoint_id"),
            ("context_handoffs", "SELECT * FROM orchestration_v2_projection_context_handoffs ORDER BY context_handoff_id"),
            ("context_transfers", "SELECT * FROM orchestration_v2_projection_context_transfers ORDER BY context_transfer_id"),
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
