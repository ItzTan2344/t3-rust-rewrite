//! ws.ts `orchestration.getThreadProjection`: ThreadManagement.getThreadSnapshotWindow with the
//! snapshot row limit (ProjectionStore.readProjection over its window SQL, forks included),
//! projectThreadProjectionForWire, then buildBoundedThreadProjection. Only that window is ported:
//! no `userTurnLimit`, `deferWork` or history anchor, which this call never passes.
//! Every function returns `None` where the original must answer.

use std::collections::{HashMap, HashSet};

use codec_rs::js::{js_trim, number};
use codec_rs::schema::date_time_utc::date_parse;
use rusqlite::types::Value as Sql;
use rusqlite::{Connection, Statement};
use serde_json::{Map, Value, json};

use crate::schema::schemas;
use crate::thread_stream::{Deduper, encode_marked};
use crate::wire_projection::{
    json_bytes, project_checkpoint, project_context_handoff, project_turn_item,
};

/// threadHistoryPaging THREAD_HISTORY_PAGE_POLICY and the snapshot row limit (`maxItems + 2`).
const MAX_USER_TURNS: usize = 10;
const MAX_ITEMS: usize = 75;
const MAX_TURN_ITEMS: usize = 500;
const MAX_RAW_TURNS: usize = 150;
const MAX_ENCODED_BYTES: i64 = 1_048_576;
const SNAPSHOT_ROW_LIMIT: i64 = 77;

#[derive(Clone, Default)]
pub(crate) struct Window {
    pub(crate) row_limit: i64,
    pub(crate) user_turn_limit: Option<i64>,
    pub(crate) defer_work: bool,
    pub(crate) anchor: Option<String>,
    pub(crate) required_run: Option<String>,
    pub(crate) fork_run_ids: Option<String>,
    suppress_local: bool,
}

#[derive(Default)]
struct Projection {
    thread: Value,
    runs: Vec<Value>,
    attempts: Vec<Value>,
    nodes: Vec<Value>,
    subagents: Vec<Value>,
    provider_sessions: Vec<Value>,
    provider_threads: Vec<Value>,
    provider_turns: Vec<Value>,
    runtime_requests: Vec<Value>,
    messages: Vec<Value>,
    plans: Vec<Value>,
    turn_items: Vec<Value>,
    checkpoint_scopes: Vec<Value>,
    checkpoints: Vec<Value>,
    context_handoffs: Vec<Value>,
    context_transfers: Vec<Value>,
    visible: Vec<Value>,
}

/// Binds each named parameter the statement uses from `params`.
pub(crate) fn bind(statement: &mut Statement, params: &[(&str, Sql)]) -> Option<()> {
    for index in 1..=statement.parameter_count() {
        let name = statement.parameter_name(index)?.trim_start_matches(':');
        let value = params.iter().find(|(n, _)| *n == name)?.1.clone();
        statement.raw_bind_parameter(index, value).ok()?;
    }
    Some(())
}

pub(crate) fn column<T: rusqlite::types::FromSql>(
    db: &Connection,
    sql: &str,
    params: &[(&str, Sql)],
) -> Option<Vec<T>> {
    let mut statement = db.prepare(sql).ok()?;
    bind(&mut statement, params)?;
    let mut rows = statement.raw_query();
    let mut out = Vec::new();
    while let Some(row) = rows.next().ok()? {
        out.push(row.get(0).ok()?);
    }
    Some(out)
}

fn decoded(db: &Connection, root: &str, sql: &str, params: &[(&str, Sql)]) -> Option<Vec<Value>> {
    column::<String>(db, sql, params)?
        .iter()
        .map(|payload| schemas().decode_json(root, payload).ok())
        .collect()
}

fn text(value: &Option<String>) -> Sql {
    value.clone().map_or(Sql::Null, Sql::Text)
}

fn str_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// ProjectionStore `cohortJson`: the field's ids across the window's items.
fn cohort(items: &[Value], field: &str) -> Option<String> {
    let mut ids = Vec::new();
    for item in items {
        match item.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => ids.push(Value::String(s.clone())),
            // `String(value)` of a non-string id; nothing stored holds one.
            Some(_) => return None,
        }
    }
    Some(Value::Array(ids).to_string())
}

const TODO_OF_SETTLED_RUN: &str = r"(live.kind = 'todo_list' AND live.run_id IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM orchestration_v2_projection_runs AS todo_run
    INDEXED BY orchestration_v2_projection_runs_run_status_idx
  WHERE todo_run.run_id = live.run_id
    AND todo_run.status IN ('queued','preparing','starting','running','waiting')
))";

fn cohort_nodes_sql() -> String {
    format!(
        r"WITH RECURSIVE retained(node_id) AS (
  SELECT value FROM json_each(:nodes)
  UNION
  SELECT node_id FROM orchestration_v2_projection_nodes AS live
    INDEXED BY orchestration_v2_projection_nodes_live_idx
  WHERE thread_id = :t AND status IN ('pending','starting','running','waiting')
    AND NOT {TODO_OF_SETTLED_RUN}
  UNION
  SELECT root_node_id FROM orchestration_v2_projection_run_attempts
  WHERE thread_id = :t AND (
    status IN ('pending','starting','running','waiting')
    OR run_id IN (SELECT value FROM json_each(:runs))
    OR run_id = :req)
  UNION
  SELECT json_extract(payload_json, '$.rootNodeId') FROM orchestration_v2_projection_runs
  WHERE thread_id = :t AND (
    status IN ('queued','preparing','starting','running','waiting')
    OR run_id IN (SELECT value FROM json_each(:runs))
    OR run_id = :req)
  UNION
  SELECT node_id FROM orchestration_v2_projection_runtime_requests
  WHERE thread_id = :t AND status IN ('pending','waiting')
  UNION
  SELECT parent_node_id FROM orchestration_v2_projection_subagents
  WHERE thread_id = :t AND status IN ('pending','starting','running','waiting')
  UNION
  SELECT node_id FROM orchestration_v2_projection_provider_turns
  WHERE thread_id = :t AND status IN ('starting','running','waiting')
  UNION
  SELECT parent.parent_node_id FROM orchestration_v2_projection_nodes AS parent
  INNER JOIN retained ON parent.node_id = retained.node_id
  WHERE parent.thread_id = :t AND parent.parent_node_id IS NOT NULL
)
SELECT retained.node_id
FROM retained
LEFT JOIN orchestration_v2_projection_nodes AS node
  ON node.node_id = retained.node_id AND node.thread_id = :t
WHERE retained.node_id IS NOT NULL
ORDER BY COALESCE(node.started_at, ''), retained.node_id ASC"
    )
}

const LATEST_TODO_SQL: &str = r"WITH latest_owner AS MATERIALIZED (
  SELECT plan.plan_id, owner.run_id, owner.provider_thread_id
  FROM orchestration_v2_projection_plans AS plan
  INNER JOIN orchestration_v2_projection_runs AS owner
    ON owner.thread_id = plan.thread_id AND owner.run_id = plan.run_id
  WHERE plan.thread_id = :t
    AND plan.kind = 'todo_list' AND plan.status <> 'superseded'
  ORDER BY owner.ordinal DESC, plan.plan_id DESC
  LIMIT 1
)
SELECT COALESCE(CASE WHEN EXISTS (
  SELECT 1 FROM orchestration_v2_projection_plans
  WHERE thread_id = :t AND run_id = owner.run_id
    AND kind = 'todo_list' AND status <> 'superseded'
    AND plan_id <> owner.plan_id
) THEN (
  SELECT plan.plan_id
  FROM orchestration_v2_projection_turn_items AS item
  CROSS JOIN orchestration_v2_projection_plans AS plan
    ON plan.plan_id = json_extract(item.payload_json, '$.planId')
  WHERE item.run_id = owner.run_id AND item.thread_id = :t
    AND item.type = 'todo_list'
    AND plan.run_id = owner.run_id AND plan.thread_id = :t
    AND plan.kind = 'todo_list' AND plan.status <> 'superseded'
  ORDER BY item.ordinal DESC
  LIMIT 1
) END, owner.plan_id) AS plan_id, owner.run_id, owner.provider_thread_id,
(
  SELECT MAX(plan_id) FROM orchestration_v2_projection_plans
  WHERE thread_id = :t AND run_id = owner.run_id
) AS last_plan_id
FROM latest_owner AS owner";

struct LatestTodo {
    plan_id: Sql,
    run_id: Sql,
    provider_thread_id: Sql,
    last_plan_id: Sql,
}

fn latest_todo(db: &Connection, thread_id: &str) -> Option<Option<LatestTodo>> {
    let mut statement = db.prepare(LATEST_TODO_SQL).ok()?;
    bind(&mut statement, &[("t", Sql::Text(thread_id.to_owned()))])?;
    let mut rows = statement.raw_query();
    let Some(row) = rows.next().ok()? else {
        return Some(None);
    };
    Some(Some(LatestTodo {
        plan_id: row.get(0).ok()?,
        run_id: row.get(1).ok()?,
        provider_thread_id: row.get(2).ok()?,
        last_plan_id: row.get(3).ok()?,
    }))
}

/// ProjectionStore.readCanonicalProjection over a window; `fields` limits the records read.
fn read_canonical(
    db: &Connection,
    thread_id: &str,
    window: &Window,
    fields: Option<&[&str]>,
) -> Option<Projection> {
    let has = |field: &str| fields.is_none_or(|f| f.contains(&field));
    let t = || ("t", Sql::Text(thread_id.to_owned()));
    let thread_payload = column::<String>(
        db,
        "SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = :t LIMIT 1",
        &[t()],
    )?
    .pop()?;
    let thread = schemas().decode_json("thread", &thread_payload).ok()?;
    let turn_items = if has("turnItems") {
        crate::thread_window::window_turn_items(db, thread_id, window)?
    } else {
        Vec::new()
    };
    let runs_json = cohort(&turn_items, "runId")?;
    let nodes_json = if fields.is_some_and(|f| {
        f.iter()
            .all(|x| matches!(*x, "runs" | "attempts" | "turnItems"))
    }) {
        cohort(&turn_items, "nodeId")?
    } else {
        let ids = column::<String>(
            db,
            &cohort_nodes_sql(),
            &[
                t(),
                ("nodes", Sql::Text(cohort(&turn_items, "nodeId")?)),
                ("runs", Sql::Text(runs_json.clone())),
                ("req", text(&window.required_run)),
            ],
        )?;
        Value::Array(ids.into_iter().map(Value::String).collect()).to_string()
    };
    let provider_threads_json = cohort(&turn_items, "providerThreadId")?;
    let provider_turns_json = cohort(&turn_items, "providerTurnId")?;
    let messages_json = cohort(&turn_items, "messageId")?;
    let plans_json = cohort(&turn_items, "planId")?;
    let checkpoints_json = cohort(&turn_items, "checkpointId")?;
    let handoffs_json = cohort(&turn_items, "contextHandoffId")?;
    let todo = if fields.is_some_and(|f| {
        !f.iter()
            .any(|x| matches!(*x, "plans" | "runs" | "providerThreads"))
    }) {
        None
    } else {
        latest_todo(db, thread_id)?
    };
    let todo_value =
        |pick: fn(&LatestTodo) -> &Sql| todo.as_ref().map_or(Sql::Null, |l| pick(l).clone());
    let runs_param = || ("runs", Sql::Text(runs_json.clone()));
    let nodes_param = || ("nodes", Sql::Text(nodes_json.clone()));
    let read = |field: &str, root: &str, sql: &str, params: &[(&str, Sql)]| -> Option<Vec<Value>> {
        if has(field) {
            decoded(db, root, sql, params)
        } else {
            Some(Vec::new())
        }
    };

    // Keep the shell's latest run even when its items are outside the newest window.
    let presented = if window.anchor.is_none() && window.required_run.is_none() {
        format!("OR run_id = {}", crate::shell::presented_shell_run_id(":t"))
    } else {
        String::new()
    };
    let runs = read(
        "runs",
        "run",
        &format!(
            r"SELECT payload_json FROM orchestration_v2_projection_runs
WHERE thread_id = :t
  AND (status IN ('queued','preparing','starting','running','waiting')
    OR run_id IN (SELECT value FROM json_each(:runs))
    OR run_id = :req
    {presented}
    OR run_id = :todo_run
    OR run_id = (
      SELECT run_id FROM orchestration_v2_projection_runs
      WHERE thread_id = :t
        AND provider_thread_id IS NOT NULL
        AND json_extract(payload_json, '$.startedAt') IS NOT NULL
        AND :todo_plan IS NOT NULL
      ORDER BY ordinal DESC
      LIMIT 1
    ))
ORDER BY ordinal ASC"
        ),
        &[
            t(),
            runs_param(),
            ("req", text(&window.required_run)),
            ("todo_run", todo_value(|l| &l.run_id)),
            ("todo_plan", todo_value(|l| &l.plan_id)),
        ],
    )?;
    let attempts = read(
        "attempts",
        "attempt",
        r"SELECT payload_json FROM orchestration_v2_projection_run_attempts
WHERE thread_id = :t
  AND (status IN ('pending','starting','running','waiting')
    OR run_id IN (SELECT value FROM json_each(:runs)))
ORDER BY run_id ASC, attempt_ordinal ASC",
        &[t(), runs_param()],
    )?;
    let nodes = if has("nodes") {
        let mut statement = db
            .prepare(
                r"SELECT node.payload_json, retained.key AS position
FROM json_each(:nodes) AS retained
CROSS JOIN orchestration_v2_projection_nodes AS node
  ON node.node_id = retained.value
WHERE node.thread_id = :t",
            )
            .ok()?;
        bind(&mut statement, &[t(), nodes_param()])?;
        let mut rows = statement.raw_query();
        let mut found = Vec::new();
        while let Some(row) = rows.next().ok()? {
            found.push((row.get::<_, i64>(1).ok()?, row.get::<_, String>(0).ok()?));
        }
        found.sort_by_key(|(position, _)| *position);
        found
            .iter()
            .map(|(_, payload)| schemas().decode_json("node", payload).ok())
            .collect::<Option<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let subagents = read(
        "subagents",
        "subagent",
        r"SELECT payload_json FROM orchestration_v2_projection_subagents
WHERE thread_id = :t
  AND (status IN ('pending','starting','running','waiting')
    OR run_id IN (SELECT value FROM json_each(:runs))
    OR parent_node_id IN (SELECT value FROM json_each(:nodes)))
ORDER BY COALESCE(started_at, ''), subagent_id ASC",
        &[t(), runs_param(), nodes_param()],
    )?;
    let provider_sessions = read(
        "providerSessions",
        "providerSession",
        r"SELECT DISTINCT sessions.payload_json
FROM orchestration_v2_projection_provider_sessions AS sessions
INNER JOIN orchestration_v2_projection_provider_session_bindings AS bindings
  ON bindings.provider_session_id = sessions.provider_session_id
LEFT JOIN orchestration_v2_projection_provider_threads AS threads
  ON threads.provider_session_id = sessions.provider_session_id
WHERE bindings.thread_id = :t
  AND (sessions.status IN ('starting','running','waiting')
    OR threads.provider_thread_id IN (SELECT value FROM json_each(:pthreads)))
ORDER BY sessions.updated_at ASC, sessions.provider_session_id ASC",
        &[t(), ("pthreads", Sql::Text(provider_threads_json.clone()))],
    )?;
    let provider_threads = read(
        "providerThreads",
        "providerThread",
        r"SELECT payload_json FROM orchestration_v2_projection_provider_threads
WHERE (thread_id = :t AND status = 'active')
  OR provider_thread_id IN (SELECT value FROM json_each(:pthreads))
  OR owner_node_id IN (SELECT value FROM json_each(:nodes))
  OR (thread_id = :t AND provider_thread_id = :todo_pthread)
ORDER BY COALESCE(first_run_ordinal, 0), provider_thread_id ASC",
        &[
            t(),
            ("pthreads", Sql::Text(provider_threads_json.clone())),
            nodes_param(),
            ("todo_pthread", todo_value(|l| &l.provider_thread_id)),
        ],
    )?;
    let provider_turns = read(
        "providerTurns",
        "providerTurn",
        r"SELECT payload_json FROM orchestration_v2_projection_provider_turns
WHERE thread_id = :t
  AND (status IN ('starting','running','waiting')
    OR provider_turn_id IN (SELECT value FROM json_each(:pturns))
    OR node_id IN (SELECT value FROM json_each(:nodes)))
ORDER BY provider_thread_id ASC, ordinal ASC",
        &[
            t(),
            ("pturns", Sql::Text(provider_turns_json.clone())),
            nodes_param(),
        ],
    )?;
    let runtime_requests = read(
        "runtimeRequests",
        "runtimeRequest",
        r"SELECT payload_json FROM orchestration_v2_projection_runtime_requests
WHERE thread_id = :t
  AND (status IN ('pending','waiting')
    OR node_id IN (SELECT value FROM json_each(:nodes))
    OR provider_turn_id IN (SELECT value FROM json_each(:pturns)))
ORDER BY created_at ASC, runtime_request_id ASC",
        &[
            t(),
            nodes_param(),
            ("pturns", Sql::Text(provider_turns_json)),
        ],
    )?;
    let messages = read(
        "messages",
        "message",
        r"SELECT payload_json FROM (
  SELECT message.payload_json, message.created_at, message.message_id
  FROM json_each(:messages) AS wanted
  CROSS JOIN orchestration_v2_projection_messages AS message
    ON message.message_id = wanted.value
  WHERE message.thread_id = :t
  UNION
  SELECT message.payload_json, message.created_at, message.message_id
  FROM orchestration_v2_projection_runs AS run
  CROSS JOIN orchestration_v2_projection_messages AS message
    ON message.run_id = run.run_id
  WHERE run.thread_id = :t
    AND run.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
    AND message.thread_id = :t
)
ORDER BY created_at ASC, message_id ASC",
        &[t(), ("messages", Sql::Text(messages_json))],
    )?;
    let plans = read(
        "plans",
        "plan",
        &format!(
            r"SELECT payload_json FROM orchestration_v2_projection_plans AS plan
WHERE plan.thread_id = :t
  AND (
    (plan.status = 'active' AND NOT {})
    OR plan.plan_id = :todo_plan
    OR plan.plan_id IN (SELECT value FROM json_each(:plans))
  )
ORDER BY CASE WHEN plan_id = :todo_plan THEN :todo_last ELSE plan_id END ASC,
  plan_id = :todo_plan ASC",
            TODO_OF_SETTLED_RUN.replace("live.", "plan.")
        ),
        &[
            t(),
            ("todo_plan", todo_value(|l| &l.plan_id)),
            ("todo_last", todo_value(|l| &l.last_plan_id)),
            ("plans", Sql::Text(plans_json)),
        ],
    )?;
    let checkpoint_scopes = read(
        "checkpointScopes",
        "checkpointScope",
        r"SELECT payload_json FROM orchestration_v2_projection_checkpoint_scopes
WHERE thread_id = :t
  AND (run_id IN (SELECT value FROM json_each(:runs))
    OR node_id IN (SELECT value FROM json_each(:nodes))
    OR kind = 'manual')
ORDER BY ordinal_within_parent ASC, scope_id ASC",
        &[t(), runs_param(), nodes_param()],
    )?;
    let checkpoints = read(
        "checkpoints",
        "checkpoint",
        r"SELECT payload_json FROM orchestration_v2_projection_checkpoints
WHERE thread_id = :t
  AND (status IN ('pending','capturing')
    OR (run_id IS NULL AND ordinal_within_scope = 0 AND status = 'ready')
    OR checkpoint_id = (
      SELECT checkpoint_id FROM orchestration_v2_projection_checkpoints
      WHERE thread_id = :t AND status = 'ready'
        AND app_run_ordinal IS NOT NULL
      ORDER BY app_run_ordinal DESC LIMIT 1
    )
    OR checkpoint_id IN (SELECT value FROM json_each(:checkpoints))
    OR run_id IN (SELECT value FROM json_each(:runs))
    OR node_id IN (SELECT value FROM json_each(:nodes)))
ORDER BY scope_id ASC, ordinal_within_scope ASC",
        &[
            t(),
            ("checkpoints", Sql::Text(checkpoints_json)),
            runs_param(),
            nodes_param(),
        ],
    )?;
    let context_handoffs = read(
        "contextHandoffs",
        "contextHandoff",
        r"SELECT json_remove(payload_json, '$.history', '$.delivery') AS payload_json
FROM orchestration_v2_projection_context_handoffs AS handoff
WHERE handoff.thread_id = :t
  AND (
    handoff.status IN ('pending', 'ready')
    OR handoff.context_handoff_id IN (SELECT value FROM json_each(:handoffs))
  )
ORDER BY rowid ASC",
        &[t(), ("handoffs", Sql::Text(handoffs_json.clone()))],
    )?;
    let context_transfers = read(
        "contextTransfers",
        "contextTransfer",
        r"SELECT payload_json FROM orchestration_v2_projection_context_transfers
WHERE (source_thread_id = :t OR target_thread_id = :t)
  AND (status IN ('pending','running','waiting')
    OR target_run_id IN (SELECT value FROM json_each(:runs))
    OR json_extract(payload_json, '$.contextHandoffId') IN
      (SELECT value FROM json_each(:handoffs)))
ORDER BY rowid ASC",
        &[t(), runs_param(), ("handoffs", Sql::Text(handoffs_json))],
    )?;
    let messages = sort_messages(messages, &turn_items)?;
    Some(Projection {
        thread,
        runs,
        attempts,
        nodes,
        subagents,
        provider_sessions,
        provider_threads,
        provider_turns,
        runtime_requests,
        messages,
        plans,
        turn_items,
        checkpoint_scopes,
        checkpoints,
        context_handoffs,
        context_transfers,
        visible: Vec::new(),
    })
}

fn epoch(value: &Value) -> Option<f64> {
    let millis = date_parse(value.as_str()?);
    (!millis.is_nan()).then_some(millis)
}

/// ProjectionStore.sortMessagesByTurnItemOrder (no stored ordinals: this read never passes them).
fn sort_messages(mut messages: Vec<Value>, items: &[Value]) -> Option<Vec<Value>> {
    let mut ordinals: HashMap<&str, f64> = HashMap::new();
    for item in items {
        if !matches!(
            str_field(item, "type"),
            Some("user_message" | "assistant_message")
        ) {
            continue;
        }
        let (Some(id), Some(ordinal)) = (str_field(item, "messageId"), item["ordinal"].as_f64())
        else {
            continue;
        };
        let entry = ordinals.entry(id).or_insert(ordinal);
        if ordinal < *entry {
            *entry = ordinal;
        }
    }
    let key = |m: &Value| -> Option<(f64, f64)> {
        let ordinal = str_field(m, "id")
            .and_then(|id| ordinals.get(id).copied())
            .unwrap_or(9_007_199_254_740_991.0);
        Some((ordinal, epoch(m.get("createdAt")?)?))
    };
    let keys = messages.iter().map(key).collect::<Option<Vec<_>>>()?;
    // The original breaks the last ties with `localeCompare`; an equal key on two ids needs it.
    let mut seen = HashSet::new();
    for (k, m) in keys.iter().zip(&messages) {
        if !seen.insert((k.0.to_bits(), k.1.to_bits())) && str_field(m, "id").is_some() {
            return None;
        }
    }
    let mut indexed: Vec<(usize, (f64, f64))> = keys.into_iter().enumerate().collect();
    indexed.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let mut slots: Vec<Option<Value>> = messages.drain(..).map(Some).collect();
    Some(
        indexed
            .into_iter()
            .filter_map(|(i, _)| slots[i].take())
            .collect(),
    )
}

fn is_held_run(run: &Value) -> bool {
    match str_field(run, "status") {
        Some("queued") => true,
        Some("cancelled") => run.get("startedAt").is_none_or(Value::is_null),
        _ => false,
    }
}

/// orchestrationV2Timeline.createOrchestrationV2TurnItemVisibility.
fn visibility<'a>(
    runs: impl Iterator<Item = (&'a str, &'a str, bool)>,
    attempts: &[Value],
    items: &[Value],
) -> impl Fn(&Value) -> bool {
    let mut statuses: HashMap<String, String> = HashMap::new();
    for (id, status, held) in runs {
        if status == "rolled_back" || held {
            statuses.insert(id.to_owned(), status.to_owned());
        } else {
            statuses.remove(id);
        }
    }
    let mut superseded: HashMap<String, HashSet<String>> = HashMap::new();
    for attempt in attempts {
        if str_field(attempt, "status") != Some("superseded") {
            continue;
        }
        superseded
            .entry(str_field(attempt, "runId").unwrap_or_default().to_owned())
            .or_default()
            .insert(
                str_field(attempt, "rootNodeId")
                    .unwrap_or_default()
                    .to_owned(),
            );
    }
    let mut interrupt_runs: HashSet<Option<String>> = HashSet::new();
    if !superseded.is_empty() {
        for item in items {
            if str_field(item, "type") == Some("run_interrupt_request")
                && str_field(item, "status") != Some("cancelled")
            {
                interrupt_runs.insert(str_field(item, "runId").map(str::to_owned));
            }
        }
    }
    move |item: &Value| {
        let run_id = str_field(item, "runId");
        let status = run_id.and_then(|id| statuses.get(id)).map(String::as_str);
        if status == Some("rolled_back") {
            return false;
        }
        if matches!(status, Some("queued" | "cancelled"))
            && str_field(item, "type") == Some("user_message")
            && str_field(item, "inputIntent") == Some("queued_turn")
        {
            return false;
        }
        !(str_field(item, "type") == Some("run_interrupt_result")
            && run_id.is_some()
            && str_field(item, "nodeId").is_some_and(|node| {
                superseded
                    .get(run_id.unwrap_or_default())
                    .is_some_and(|roots| roots.contains(node))
            })
            && !interrupt_runs.contains(&run_id.map(str::to_owned)))
    }
}

fn run_view(run: &Value) -> (&str, &str, bool) {
    (
        str_field(run, "id").unwrap_or_default(),
        str_field(run, "status").unwrap_or_default(),
        is_held_run(run),
    )
}

fn row(position: usize, visibility: &str, item: &Value) -> Value {
    json!({
        "position": position,
        "visibility": visibility,
        "sourceThreadId": item["threadId"],
        "sourceItemId": item["id"],
        "item": item,
    })
}

/// ProjectionStore.activeLocalTurnItems.
fn local_visible(p: &Projection) -> Vec<Value> {
    let visible = visibility(p.runs.iter().map(run_view), &p.attempts, &p.turn_items);
    p.turn_items
        .iter()
        .filter(|item| visible(item))
        .enumerate()
        .map(|(i, item)| row(i, "local", item))
        .collect()
}

/// ProjectionStore.inheritedRunFork: (source thread, source run).
fn inherited_run_fork(thread: &Value) -> Option<(String, String)> {
    let forked = thread.get("forkedFrom")?;
    if str_field(forked, "type") != Some("run")
        || thread["lineage"]["sideChat"] == Value::Bool(true)
    {
        return None;
    }
    Some((
        str_field(forked, "threadId")?.to_owned(),
        str_field(forked, "runId")?.to_owned(),
    ))
}

const FORK_SOURCE_RUN_IDS_SQL: &str = r"SELECT COALESCE(fork.fork_run_ids_json, (
  SELECT json_group_array(run.run_id)
  FROM orchestration_v2_projection_runs AS run
  WHERE run.thread_id = json_extract(fork.payload_json, '$.forkedFrom.threadId')
    AND run.ordinal <= (
      SELECT ordinal FROM orchestration_v2_projection_runs
      WHERE run_id = json_extract(fork.payload_json, '$.forkedFrom.runId')
    )
    AND NOT COALESCE(
      run.status = 'rolled_back' AND julianday(run.completed_at) < julianday(fork.created_at), 0
    )
)) AS run_ids
FROM orchestration_v2_projection_threads AS fork WHERE fork.thread_id = :t";

/// ProjectionStore.getForkSourceRunIds, decoded as `Schema.Array(RunId)` from JSON.
fn fork_source_run_ids(db: &Connection, thread_id: &str) -> Option<Vec<String>> {
    let text = column::<Option<String>>(
        db,
        FORK_SOURCE_RUN_IDS_SQL,
        &[("t", Sql::Text(thread_id.to_owned()))],
    )?
    .pop()
    .flatten()
    .unwrap_or_else(|| "[]".into());
    let ids: Vec<Value> = serde_json::from_str(&text).ok()?;
    ids.iter()
        .map(|id| {
            let id = id.as_str()?;
            // RunId trims on decode; an id it would change is the original's to read.
            (!id.is_empty() && js_trim(id) == id).then(|| id.to_owned())
        })
        .collect()
}

const SOURCE_ANCHOR_SQL: &str = r"WITH fork_run AS (
  SELECT ordinal FROM orchestration_v2_projection_runs
  WHERE thread_id = :src AND run_id = :run
  LIMIT 1
), fork_boundary AS (
  SELECT (
    SELECT item.ordinal FROM orchestration_v2_projection_turn_items AS item
    WHERE item.run_id = run.run_id
    ORDER BY item.ordinal DESC
    LIMIT 1
  ) AS ordinal
  FROM orchestration_v2_projection_runs AS run
  WHERE run.thread_id = :src
    AND run.ordinal <= (SELECT ordinal FROM fork_run)
    AND EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
      WHERE item.run_id = run.run_id
      LIMIT 1
    )
  ORDER BY run.ordinal DESC
  LIMIT 1
), effective_boundary AS (
  SELECT COALESCE(
    (SELECT ordinal FROM fork_boundary),
    (
      SELECT ordinal FROM orchestration_v2_projection_turn_items
      WHERE thread_id = :src AND run_id IS NULL
        AND json_extract(payload_json, '$.historyOrigin') = 'v1_import'
      ORDER BY ordinal DESC, turn_item_id DESC
      LIMIT 1
    ),
    -1
  ) AS ordinal
)
SELECT turn_item_id FROM orchestration_v2_projection_turn_items
WHERE thread_id = :src
  AND ordinal <= COALESCE((SELECT ordinal FROM effective_boundary), -1)
ORDER BY ordinal DESC, turn_item_id DESC
LIMIT 1";

/// ProjectionStore.readProjection for a window with no user-turn limit and no history anchor.
fn read_projection(
    db: &Connection,
    thread_id: &str,
    seen: &HashSet<String>,
    window: &Window,
) -> Option<Projection> {
    let local = if window.suppress_local {
        Window {
            row_limit: 0,
            anchor: None,
            ..window.clone()
        }
    } else {
        window.clone()
    };
    let fields: Option<&[&str]> = (!seen.is_empty()).then_some(&["runs", "attempts", "turnItems"]);
    let mut projection = read_canonical(db, thread_id, &local, fields)?;
    let Some((source, source_run)) =
        inherited_run_fork(&projection.thread).filter(|(s, _)| !seen.contains(s))
    else {
        projection.visible = local_visible(&projection);
        return Some(projection);
    };
    // Page unanchored local segments fully before inherited turns affect the boundary.
    if window.user_turn_limit.is_some()
        && local.row_limit > 0
        && projection.turn_items.len() as i64 >= local.row_limit
        && !projection.turn_items.iter().any(is_user_turn)
    {
        projection.visible = local_visible(&projection);
        return Some(projection);
    }
    let inherited = fork_source_run_ids(db, thread_id)?;
    let anchor = column::<String>(
        db,
        SOURCE_ANCHOR_SQL,
        &[
            ("src", Sql::Text(source.clone())),
            ("run", Sql::Text(source_run.clone())),
        ],
    )?
    .pop();
    let source_window = Window {
        row_limit: window.row_limit,
        user_turn_limit: window.user_turn_limit,
        defer_work: window.defer_work,
        required_run: Some(source_run.clone()),
        fork_run_ids: Some(
            Value::Array(inherited.iter().cloned().map(Value::String).collect()).to_string(),
        ),
        suppress_local: anchor.is_none(),
        anchor,
    };
    // Filled local pages need only the inherited count for cursor positions.
    if let Some(limit) = window.user_turn_limit.filter(|_| seen.is_empty()) {
        let user_turns = local_visible(&projection)
            .iter()
            .filter(|r| is_user_turn(&r["item"]))
            .count() as i64;
        if user_turns >= limit.max(MAX_USER_TURNS as i64) {
            let count_window = Window {
                row_limit: if source_window.suppress_local {
                    0
                } else {
                    source_window.row_limit
                },
                ..source_window.clone()
            };
            let counted =
                crate::thread_window::inherited_row_count(db, &source, &source_run, &count_window)?;
            if let Some(count) = counted {
                projection.visible = fork_visible(
                    &projection,
                    None,
                    &source,
                    &source_run,
                    &inherited,
                    usize::try_from(count).ok()?,
                )?;
                return Some(projection);
            }
        }
    }
    let mut seen_more = seen.clone();
    seen_more.insert(thread_id.to_owned());
    let source_projection = read_projection(db, &source, &seen_more, &source_window)?;
    projection.visible = fork_visible(
        &projection,
        Some(&source_projection),
        &source,
        &source_run,
        &inherited,
        0,
    )?;
    Some(projection)
}

/// ProjectionStore.buildVisibleTurnItems for a run fork: the source's rows through the fork's
/// run (none when only their count is known), the marker, then the local rows, numbered from
/// `offset`.
fn fork_visible(
    p: &Projection,
    source: Option<&Projection>,
    source_thread: &str,
    source_run: &str,
    inherited_run_ids: &[String],
    offset: usize,
) -> Option<Vec<Value>> {
    let mut rows: Vec<Value> = Vec::new();
    // visibleTurnItemsThroughRun: nothing when the fork's run is outside the source read.
    if let Some((source, run)) = source.and_then(|source| {
        let run = source
            .runs
            .iter()
            .find(|r| str_field(r, "id") == Some(source_run))?;
        Some((source, run))
    }) {
        let fork_ordinal = run["ordinal"].as_f64()?;
        let members: HashSet<&str> = inherited_run_ids.iter().map(String::as_str).collect();
        let run_ordinals: HashMap<&str, f64> = source
            .runs
            .iter()
            .filter(|r| str_field(r, "id").is_some_and(|id| members.contains(id)))
            .filter_map(|r| Some((str_field(r, "id")?, r["ordinal"].as_f64()?)))
            .collect();
        // createInheritedTurnItemVisibility: rollbacks after the fork stay visible, unless their
        // input was never delivered.
        let cancelled: HashSet<&str> = source
            .attempts
            .iter()
            .filter(|a| str_field(a, "status") == Some("cancelled"))
            .filter_map(|a| str_field(a, "runId"))
            .collect();
        let inherited_runs = source.runs.iter().filter_map(|r| {
            let (id, status, held) = run_view(r);
            if status != "rolled_back" {
                Some((id, status, held))
            } else if cancelled.contains(id) {
                Some((
                    id,
                    "cancelled",
                    r.get("startedAt").is_none_or(Value::is_null),
                ))
            } else {
                None
            }
        });
        let visible = visibility(inherited_runs, &source.attempts, &source.turn_items);
        let source_id = str_field(&source.thread, "id");
        for prefix in &source.visible {
            let item = &prefix["item"];
            if str_field(item, "threadId") != source_id || str_field(item, "type") == Some("fork") {
                let mut inherited = prefix.clone();
                inherited["visibility"] = json!("inherited");
                rows.push(inherited);
            }
        }
        let v1 = str_field(&source.thread, "historyOrigin") == Some("v1_import");
        for item in &source.turn_items {
            let at_or_before = match str_field(item, "runId") {
                None => v1,
                Some(id) => run_ordinals.get(id).is_some_and(|o| *o <= fork_ordinal),
            };
            if visible(item) && at_or_before {
                rows.push(row(0, "inherited", item));
            }
        }
    }
    let created = p.thread.get("createdAt")?.clone();
    let target = p.thread.get("id")?.clone();
    let marker = json!({
        "id": format!("turn-item:fork:{}", target.as_str()?),
        "threadId": target,
        "runId": null,
        "nodeId": null,
        "providerTurnId": null,
        "nativeItemRef": null,
        "parentItemId": null,
        "ordinal": 0,
        "status": "completed",
        "title": "Forked from conversation",
        "startedAt": null,
        "completedAt": created,
        "updatedAt": created,
        "type": "fork",
        "source": { "type": "run", "threadId": source_thread, "runId": source_run },
        "targetThreadId": target,
    });
    rows.push(json!({
        "position": 0,
        "visibility": "synthetic",
        "sourceThreadId": source_thread,
        "sourceItemId": marker["id"],
        "item": marker,
    }));
    rows.extend(local_visible(p));
    for (position, r) in rows.iter_mut().enumerate() {
        r["position"] = json!(position + offset);
    }
    Some(rows)
}

const PENDING_CARDS_SQL: &str = r"SELECT item.payload_json
FROM orchestration_v2_projection_runtime_requests AS request
CROSS JOIN orchestration_v2_projection_turn_items AS item
  ON item.node_id = request.node_id
  AND item.type IN ('approval_request', 'user_input_request')
  AND json_extract(item.payload_json, '$.requestId') = request.runtime_request_id
WHERE request.thread_id = :t AND request.status = 'pending'
  AND item.thread_id = :t";

const SNAPSHOT_SEQUENCE_SQL: &str = r"SELECT MAX(sequence) AS snapshot_sequence
FROM orchestration_events
WHERE application_event_version = 2
  AND aggregate_kind = 'thread'
  AND stream_id = :t";

/// ws.ts getThreadProjection for an already decoded thread id.
pub fn thread_projection(db: &Connection, thread_id: &str) -> Option<Value> {
    let window = Window {
        row_limit: SNAPSHOT_ROW_LIMIT,
        ..Window::default()
    };
    let (projection, sequence) = snapshot_window(db, thread_id, &window)?;
    encode(bounded(for_wire(projection)?, sequence)?.0)
}

/// What a subscribeThread client accepts in its snapshot (`acceptBoundedSnapshot` is required).
#[derive(Clone, Copy, Default)]
pub(crate) struct SnapshotFlags {
    pub(crate) defer_work: bool,
    pub(crate) compact_turn_items: bool,
    pub(crate) dedupe: bool,
    pub(crate) compact_ids: bool,
}

/// ws.ts snapshotThenLive's bounded snapshot: its sequence, the encoded stream item, and the
/// live deduper that has seen it (when bodies are deduped).
pub(crate) struct ThreadSnapshot {
    pub(crate) sequence: i64,
    pub(crate) item: Value,
    pub(crate) live: Option<Deduper>,
}

/// getThreadSnapshotWindow with the user-turn limit, then ThreadStream.buildBoundedThreadStreamSnapshot.
pub(crate) fn thread_snapshot(
    db: &Connection,
    thread_id: &str,
    flags: SnapshotFlags,
) -> Option<ThreadSnapshot> {
    let window = Window {
        row_limit: SNAPSHOT_ROW_LIMIT,
        user_turn_limit: Some(MAX_USER_TURNS as i64),
        defer_work: flags.defer_work,
        ..Window::default()
    };
    let (projection, sequence) = snapshot_window(db, thread_id, &window)?;
    // capProjectionCheckpointFilesForWire changes nothing: for_wire capped every checkpoint and item.
    let (mut p, bounds) = bounded(for_wire(projection)?, sequence)?;
    let thread = p.thread["id"].clone();
    if flags.dedupe {
        let source = Deduper::of_records(&p.messages, &p.checkpoints, &p.subagents, false);
        for r in p.visible.iter_mut().filter(|r| is_local_row(&thread, r)) {
            source.dedupe_turn_item(&mut r["item"]);
        }
        for item in &mut p.turn_items {
            source.dedupe_turn_item(item);
        }
    }
    let live = flags
        .dedupe
        .then(|| Deduper::of_records(&p.messages, &p.checkpoints, &p.subagents, true));
    // omitLocalVisibleTurnItems: wire projection and dedupe keep one object per thread and item
    // id, so the original's identity check is a check of those ids.
    let mut omitted = 0;
    if flags.compact_turn_items {
        for r in p.visible.iter().filter(|r| is_local_row(&thread, r)) {
            let same = p.turn_items.get(omitted).is_some_and(|i| {
                i["threadId"] == r["item"]["threadId"] && i["id"] == r["item"]["id"]
            });
            if !same {
                omitted = 0;
                break;
            }
            omitted += 1;
        }
        p.turn_items.drain(..omitted);
    }
    let projection = encode(p)?;
    let mut item = json!({
        "kind": "snapshot",
        "snapshotSequence": sequence,
        "projection": projection,
        "historyCursor": bounds.history_cursor,
        "hasMoreHistory": bounds.has_more_history,
        "latestLocalTurnOrdinal": bounds.latest_local_turn_ordinal,
    });
    if omitted > 0 {
        item["turnItemsOmitLocalVisible"] = json!(true);
    }
    if flags.compact_ids {
        let mut ids = Vec::new();
        item["projection"] = intern_record_ids(&item["projection"], &mut ids);
        item["ids"] = Value::Array(ids);
    }
    Some(ThreadSnapshot {
        sequence,
        item,
        live,
    })
}

/// orchestrationV2IdTable internRecordIds: on each record of `container`, values under `id`,
/// `*Id` and `*Ids` become positions in `ids`.
fn intern_record_ids(container: &Value, ids: &mut Vec<Value>) -> Value {
    fn reference(value: &Value, ids: &mut Vec<Value>) -> Value {
        if !(value.is_string() || value.is_number()) {
            return value.clone();
        }
        let at = ids.iter().position(|v| v == value).unwrap_or_else(|| {
            ids.push(value.clone());
            ids.len() - 1
        });
        json!(at)
    }
    fn record(r: &Map<String, Value>, ids: &mut Vec<Value>) -> Value {
        let mut out = Map::new();
        for (key, value) in r {
            let v = if key == "id" || key.ends_with("Id") {
                reference(value, ids)
            } else if let (true, Some(list)) = (key.ends_with("Ids"), value.as_array()) {
                Value::Array(list.iter().map(|v| reference(v, ids)).collect())
            } else if let (true, Some(item)) = (key == "item", value.as_object()) {
                record(item, ids)
            } else {
                value.clone()
            };
            out.insert(key.clone(), v);
        }
        Value::Object(out)
    }
    let Some(container) = container.as_object() else {
        return container.clone();
    };
    let mut out = Map::new();
    for (key, value) in container {
        let v = match value {
            Value::Array(list) => Value::Array(
                list.iter()
                    .map(|r| r.as_object().map_or_else(|| r.clone(), |r| record(r, ids)))
                    .collect(),
            ),
            Value::Object(r) => record(r, ids),
            other => other.clone(),
        };
        out.insert(key.clone(), v);
    }
    Value::Object(out)
}

/// ThreadManagement.getThreadSnapshotWindow over `window` in one transaction: the projection
/// with its pending request cards, and the snapshot sequence. `None` for a pending V1 import or a
/// deleted thread.
fn snapshot_window(db: &Connection, thread_id: &str, window: &Window) -> Option<(Projection, i64)> {
    let tx = db.unchecked_transaction().ok()?;
    // ThreadManagement.ensureProjectionTranscript imports a migrated V1 transcript first: a write.
    let pending_import = column::<i64>(
        &tx,
        "SELECT 1 FROM orchestration_v2_legacy_imports WHERE thread_id = :t AND transcript_imported_at IS NULL",
        &[("t", Sql::Text(thread_id.to_owned()))],
    )
    .unwrap_or_default();
    if !pending_import.is_empty() {
        return None;
    }
    let mut projection = read_projection(&tx, thread_id, &HashSet::new(), window)?;
    // A deleted thread answers "not found", the original's error.
    if !projection
        .thread
        .get("deletedAt")
        .is_some_and(Value::is_null)
    {
        return None;
    }
    let retained: HashSet<String> = projection
        .turn_items
        .iter()
        .filter_map(|i| str_field(i, "id").map(str::to_owned))
        .collect();
    let cards: Vec<Value> = decoded(
        &tx,
        "turnItem",
        PENDING_CARDS_SQL,
        &[("t", Sql::Text(thread_id.to_owned()))],
    )?
    .into_iter()
    .filter(|i| str_field(i, "id").is_some_and(|id| !retained.contains(id)))
    .collect();
    if !cards.is_empty() {
        projection.turn_items.extend(cards);
        // `ordinal - ordinal || id.localeCompare(id)`: equal ordinals on two items need the collator.
        let mut ordinals = HashSet::new();
        for item in &projection.turn_items {
            if !ordinals.insert(item["ordinal"].as_f64()?.to_bits()) {
                return None;
            }
        }
        projection.turn_items.sort_by(|a, b| {
            a["ordinal"]
                .as_f64()
                .partial_cmp(&b["ordinal"].as_f64())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }
    let sequence: Option<i64> = column::<Option<i64>>(
        &tx,
        SNAPSHOT_SEQUENCE_SQL,
        &[("t", Sql::Text(thread_id.to_owned()))],
    )?
    .pop()
    .flatten();
    drop(tx);
    Some((projection, sequence.unwrap_or(0)))
}

/// WireProjection.projectThreadProjectionForWire.
fn for_wire(mut p: Projection) -> Option<Projection> {
    p.checkpoints = p.checkpoints.into_iter().map(project_checkpoint).collect();
    p.context_handoffs = p
        .context_handoffs
        .into_iter()
        .map(project_context_handoff)
        .collect();
    p.turn_items = p
        .turn_items
        .iter()
        .map(project_turn_item)
        .collect::<Option<_>>()?;
    for r in &mut p.visible {
        let item = project_turn_item(&r["item"])?;
        r["item"] = item;
    }
    Some(p)
}

fn is_turn_start(item: &Value) -> bool {
    str_field(item, "type") == Some("user_message")
        && matches!(
            str_field(item, "inputIntent"),
            Some("turn_start" | "queued_turn")
        )
}

fn is_user_turn(item: &Value) -> bool {
    is_turn_start(item) && str_field(item, "createdBy") == Some("user")
}

fn is_local_row(thread_id: &Value, r: &Value) -> bool {
    r["visibility"] == "local" || r["sourceThreadId"] == *thread_id
}

fn is_retained_dependency(item: &Value, pending: &HashSet<&str>) -> bool {
    match str_field(item, "type") {
        Some("run_interrupt_request") => true,
        Some("user_input_request" | "approval_request") => {
            str_field(item, "requestId").is_some_and(|id| pending.contains(id))
        }
        _ => false,
    }
}

fn whole(
    p: &Projection,
    messages: Vec<Value>,
    turn_items: Vec<Value>,
    visible: Vec<Value>,
) -> Value {
    json!({
        "thread": p.thread,
        "runs": p.runs,
        "attempts": p.attempts,
        "nodes": p.nodes,
        "subagents": p.subagents,
        "providerSessions": p.provider_sessions,
        "providerThreads": p.provider_threads,
        "providerTurns": p.provider_turns,
        "runtimeRequests": p.runtime_requests,
        "messages": messages,
        "plans": p.plans,
        "turnItems": turn_items,
        "checkpointScopes": p.checkpoint_scopes,
        "checkpoints": p.checkpoints,
        "contextHandoffs": p.context_handoffs,
        "contextTransfers": p.context_transfers,
        "visibleTurnItems": visible,
        "updatedAt": p.thread["updatedAt"],
    })
}

/// threadHistoryPaging.buildBoundedThreadProjection with the snapshot page policy.
/// buildBoundedThreadProjection's window fields beside the projection.
pub(crate) struct Bounds {
    pub(crate) history_cursor: Option<String>,
    pub(crate) has_more_history: bool,
    pub(crate) latest_local_turn_ordinal: Value,
}

fn bounded(mut p: Projection, snapshot_sequence: i64) -> Option<(Projection, Bounds)> {
    let thread_id = p.thread["id"].clone();
    // computeLatestLocalTurnOrdinal: over every item read, before bounding.
    let mut latest_local: Option<&Value> = None;
    for item in &p.turn_items {
        if latest_local.is_none_or(|l| item["ordinal"].as_f64() > l.as_f64()) {
            latest_local = Some(&item["ordinal"]);
        }
    }
    let latest_local_turn_ordinal = latest_local.cloned().unwrap_or(Value::Null);
    let run_ordinals: HashMap<&str, f64> = p
        .runs
        .iter()
        .filter_map(|r| Some((str_field(r, "id")?, r["ordinal"].as_f64()?)))
        .collect();
    let mut latest_todo: Option<String> = None;
    let mut latest_ordinal = -1.0;
    for plan in &p.plans {
        let ordinal = str_field(plan, "runId").and_then(|id| run_ordinals.get(id).copied());
        if str_field(plan, "kind") == Some("todo_list")
            && str_field(plan, "status") != Some("superseded")
            && ordinal.is_some_and(|o| o >= latest_ordinal)
        {
            latest_todo = str_field(plan, "id").map(str::to_owned);
            latest_ordinal = ordinal.unwrap_or_default();
        }
    }
    let is_latest =
        |plan: &Value| latest_todo.is_some() && str_field(plan, "id") == latest_todo.as_deref();
    let all_plans = std::mem::take(&mut p.plans);
    let all_handoffs = std::mem::take(&mut p.context_handoffs);
    let live_handoff = |h: &Value| matches!(str_field(h, "status"), Some("pending" | "ready"));
    p.plans = all_plans
        .iter()
        .filter(|plan| str_field(plan, "status") == Some("active") || is_latest(plan))
        .cloned()
        .collect();
    p.context_handoffs = all_handoffs
        .iter()
        .filter(|h| live_handoff(h))
        .cloned()
        .collect();

    let pending: HashSet<&str> = p
        .runtime_requests
        .iter()
        .filter(|r| str_field(r, "status") == Some("pending"))
        .filter_map(|r| str_field(r, "id"))
        .collect();
    let reserve: i64 = p
        .turn_items
        .iter()
        .filter(|i| is_retained_dependency(i, &pending))
        .map(|i| json_bytes(i) as i64)
        .sum();
    let control = json_bytes(&whole(&p, Vec::new(), Vec::new(), Vec::new())) as i64;
    let budget = ((MAX_ENCODED_BYTES / 2 - reserve).max(0))
        .max(MAX_ENCODED_BYTES - reserve - control - 1_024);

    // selectOlderTimelinePage over every visible row, newest first.
    let items = &p.visible;
    let has_user_turn = items.iter().any(|r| is_user_turn(&r["item"]));
    let max_items = if has_user_turn {
        MAX_TURN_ITEMS
    } else {
        MAX_ITEMS
    };
    let mut started = HashSet::new();
    let turn_starts: Vec<bool> = items
        .iter()
        .map(|r| {
            let item = &r["item"];
            let kind = str_field(item, "type");
            if !matches!(kind, Some("user_message" | "notification")) {
                return false;
            }
            let run = str_field(item, "runId");
            let first = run.is_some_and(|id| !started.contains(id));
            if let Some(id) = run {
                started.insert(id.to_owned());
            }
            if kind == Some("notification") {
                first
            } else {
                is_turn_start(item)
            }
        })
        .collect();
    let mut selected: Vec<&Value> = Vec::new();
    let (mut bytes, mut user_turns, mut raw_turns) = (0_i64, 0, 0);
    for index in (0..items.len()).rev() {
        let r = &items[index];
        if !selected.is_empty()
            && (selected.len() >= max_items
                || (has_user_turn && (user_turns >= MAX_USER_TURNS || raw_turns >= MAX_RAW_TURNS)))
        {
            break;
        }
        let mut cost = json_bytes(r) as i64;
        if is_local_row(&thread_id, r) {
            cost += json_bytes(&r["item"]) as i64;
        }
        if !selected.is_empty() && bytes + cost > budget {
            break;
        }
        selected.push(r);
        bytes += cost;
        if is_user_turn(&r["item"]) {
            user_turns += 1;
        }
        if turn_starts[index] {
            raw_turns += 1;
        }
    }
    if user_turns == 0 {
        selected.truncate(MAX_ITEMS);
    }
    // selectOlderTimelinePage's cursor: the oldest row kept, found by its source identity.
    let oldest_index = selected.last().and_then(|oldest| {
        items.iter().position(|r| {
            r["sourceThreadId"] == oldest["sourceThreadId"]
                && r["sourceItemId"] == oldest["sourceItemId"]
        })
    });
    let has_more_history = oldest_index.is_some_and(|i| i > 0);
    let history_cursor = match selected.last() {
        Some(oldest) if has_more_history => {
            let ordinal = match oldest["item"].get("ordinal") {
                Some(o) if oldest["visibility"] == "local" => Some(o.as_i64()?),
                _ => None,
            };
            Some(crate::thread_window::history_cursor(
                snapshot_sequence,
                &js_string_of(&oldest["sourceThreadId"]),
                &js_string_of(&oldest["sourceItemId"]),
                oldest["position"].as_i64()?,
                ordinal,
                false,
            ))
        }
        _ => None,
    };
    selected.reverse();
    let visible: Vec<Value> = selected
        .into_iter()
        .enumerate()
        .map(|(position, r)| {
            let mut r = r.clone();
            r["position"] = json!(position);
            r
        })
        .collect();

    let visible_local: HashSet<&str> = visible
        .iter()
        .filter(|r| is_local_row(&thread_id, r))
        .filter_map(|r| r["sourceItemId"].as_str())
        .collect();
    let mut turn_items: Vec<Value> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    let window_items = visible
        .iter()
        .filter(|r| is_local_row(&thread_id, r))
        .map(|r| r["item"].clone());
    let dependencies = p
        .turn_items
        .iter()
        .filter(|i| is_retained_dependency(i, &pending))
        .filter(|i| str_field(i, "id").is_none_or(|id| !visible_local.contains(id)))
        .cloned();
    // A Map keyed by id: a later duplicate replaces the value and keeps the first position.
    for item in window_items.chain(dependencies) {
        let key = item["id"].as_str().unwrap_or_default().to_owned();
        match index.get(&key) {
            Some(&at) => turn_items[at] = item,
            None => {
                index.insert(key, turn_items.len());
                turn_items.push(item);
            }
        }
    }

    let visible_plans: HashSet<&str> = turn_items
        .iter()
        .filter(|i| matches!(str_field(i, "type"), Some("proposed_plan" | "todo_list")))
        .filter_map(|i| str_field(i, "planId"))
        .collect();
    let visible_handoffs: HashSet<&str> = turn_items
        .iter()
        .filter(|i| str_field(i, "type") == Some("handoff"))
        .filter_map(|i| str_field(i, "contextHandoffId"))
        .collect();
    let plans = all_plans
        .iter()
        .filter(|plan| {
            str_field(plan, "status") == Some("active")
                || is_latest(plan)
                || str_field(plan, "id").is_some_and(|id| visible_plans.contains(id))
        })
        .map(|plan| {
            if str_field(plan, "status") == Some("active") || is_latest(plan) {
                return plan.clone();
            }
            let mut plan = plan.clone();
            if str_field(&plan, "kind") == Some("proposed_plan") {
                plan["markdown"] = json!("");
            } else if let Some(map) = plan.as_object_mut() {
                map.remove("explanation");
            }
            plan["detailInTurnItem"] = json!(true);
            plan
        })
        .collect();
    let handoffs = all_handoffs
        .iter()
        .filter(|h| {
            live_handoff(h) || str_field(h, "id").is_some_and(|id| visible_handoffs.contains(id))
        })
        .map(|h| {
            if live_handoff(h) {
                return h.clone();
            }
            let mut h = h.clone();
            h["summaryText"] = json!("");
            h["detailInTurnItem"] = json!(true);
            h
        })
        .collect();
    let messages = bounded_messages(&p, &turn_items);
    let bounds = Bounds {
        history_cursor,
        has_more_history,
        latest_local_turn_ordinal,
    };
    Some((
        Projection {
            plans,
            context_handoffs: handoffs,
            messages,
            turn_items,
            visible,
            ..p
        },
        bounds,
    ))
}

/// threadHistoryPaging.messagesForBoundedProjection.
fn bounded_messages(p: &Projection, turn_items: &[Value]) -> Vec<Value> {
    let mut message_ids: HashSet<String> = turn_items
        .iter()
        .filter_map(|i| i.get("messageId").map(js_string_of))
        .collect();
    let mut latest: Option<&Value> = None;
    for run in &p.runs {
        if latest.is_none_or(|l| run["ordinal"].as_f64() > l["ordinal"].as_f64()) {
            latest = Some(run);
        }
    }
    let mut run_ids: HashSet<String> = HashSet::new();
    for run in &p.runs {
        let is_latest = latest.is_some_and(|l| l["id"] == run["id"]);
        if is_latest
            || matches!(
                str_field(run, "status"),
                Some("preparing" | "starting" | "running" | "waiting" | "queued")
            )
        {
            run_ids.insert(js_string_of(&run["id"]));
            message_ids.insert(js_string_of(&run["userMessageId"]));
        }
    }
    p.messages
        .iter()
        .filter(|m| {
            message_ids.contains(&js_string_of(&m["id"]))
                || m.get("runId")
                    .is_some_and(|r| !r.is_null() && run_ids.contains(&js_string_of(r)))
                || m.get("delegatedCompletion").is_some()
                || m.get("workflowScript") == Some(&Value::Bool(true))
        })
        .cloned()
        .collect()
}

fn js_string_of(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => "null".into(),
        other => other.to_string(),
    }
}

/// The RPC success value: the projection encoded with its contracts schema.
fn encode(p: Projection) -> Option<Value> {
    let s = schemas();
    let all = |root: &str, items: &[Value]| -> Option<Value> {
        items
            .iter()
            .map(|v| s.encode(root, v).ok())
            .collect::<Option<Vec<_>>>()
            .map(Value::Array)
    };
    let visible = p
        .visible
        .iter()
        .map(|r| {
            let mut out = Map::new();
            let position = r["position"].as_f64()?;
            out.insert("position".into(), number(position));
            out.insert("visibility".into(), r["visibility"].clone());
            out.insert("sourceThreadId".into(), r["sourceThreadId"].clone());
            out.insert("sourceItemId".into(), r["sourceItemId"].clone());
            out.insert("item".into(), encode_marked("turnItem", &r["item"])?);
            Some(Value::Object(out))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(json!({
        "thread": s.encode("thread", &p.thread).ok()?,
        "runs": all("run", &p.runs)?,
        "attempts": all("attempt", &p.attempts)?,
        "nodes": all("node", &p.nodes)?,
        "subagents": all("subagent", &p.subagents)?,
        "providerSessions": all("providerSession", &p.provider_sessions)?,
        "providerThreads": all("providerThread", &p.provider_threads)?,
        "providerTurns": all("providerTurn", &p.provider_turns)?,
        "runtimeRequests": all("runtimeRequest", &p.runtime_requests)?,
        "messages": all("message", &p.messages)?,
        "plans": p
            .plans
            .iter()
            .map(|plan| {
                let mut encoded = s.encode("plan", plan).ok()?;
                // A folded todo list's `explanation: undefined` goes out as null.
                if plan["kind"] == "todo_list" && plan["detailInTurnItem"] == true {
                    crate::thread_stream::put_after(encoded.as_object_mut()?, "steps", "explanation");
                }
                Some(encoded)
            })
            .collect::<Option<Vec<_>>>()?,
        "turnItems": p
            .turn_items
            .iter()
            .map(|i| encode_marked("turnItem", i))
            .collect::<Option<Vec<_>>>()?,
        "checkpointScopes": all("checkpointScope", &p.checkpoint_scopes)?,
        "checkpoints": all("checkpoint", &p.checkpoints)?,
        "contextHandoffs": all("contextHandoff", &p.context_handoffs)?,
        "contextTransfers": all("contextTransfer", &p.context_transfers)?,
        "visibleTurnItems": Value::Array(visible),
        "updatedAt": p.thread.get("updatedAt")?.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Run by `scripts/check-thread-projection.mjs`, which copies a database and records the original.
    #[test]
    #[ignore = "needs the oracle file from scripts/check-thread-projection.mjs"]
    fn thread_projection_matches_original() {
        let path = std::env::var("T3_PROJECTION_ORACLE").expect("T3_PROJECTION_ORACLE");
        let oracle: Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("oracle")).expect("json");
        let cases = oracle["cases"].as_array().expect("cases");
        let (mut answered, mut failures) = (0, Vec::new());
        for case in cases {
            let db = Connection::open_with_flags(
                case["db"].as_str().expect("db"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .expect("open");
            let id = case["threadId"].as_str().expect("id");
            let actual = match case.get("flags").filter(|f| f.is_object()) {
                None => thread_projection(&db, id),
                Some(f) => {
                    let flag = |k: &str| f[k] == Value::Bool(true);
                    let flags = SnapshotFlags {
                        defer_work: flag("deferWork"),
                        compact_turn_items: flag("compactTurnItems"),
                        dedupe: flag("dedupeBodies"),
                        compact_ids: flag("compactIds"),
                    };
                    thread_snapshot(&db, id, flags).map(|s| s.item)
                }
            };
            let Some(actual) = actual else {
                if case.get("result").is_some() {
                    eprintln!(
                        "fallback: {id} {}",
                        case.get("flags").map(Value::to_string).unwrap_or_default()
                    );
                }
                continue;
            };
            answered += 1;
            // Byte for byte: key order is part of the wire answer.
            let same = case.get("result").is_some_and(|r| {
                serde_json::to_string(r).ok() == serde_json::to_string(&actual).ok()
            });
            if !same {
                eprintln!(
                    "differs: {id} {}",
                    case.get("flags").map(Value::to_string).unwrap_or_default()
                );
                failures.push((id.to_owned(), case.get("result").cloned(), actual));
            }
        }
        if let Ok(only) = std::env::var("T3_PROJECTION_ONLY") {
            failures.retain(|(id, _, _)| *id == only);
        }
        for (id, expected, actual) in failures.iter().take(5) {
            eprintln!(
                "{id} (original vs rust) {}",
                first_diff(expected.as_ref(), Some(actual))
            );
        }
        eprintln!(
            "{}/{} answered by Rust match ({} fall back)",
            answered - failures.len(),
            answered,
            cases.len() - answered
        );
        assert!(failures.is_empty());
    }

    fn first_diff(a: Option<&Value>, b: Option<&Value>) -> String {
        fn walk(path: String, a: Option<&Value>, b: Option<&Value>) -> Option<String> {
            match (a, b) {
                (Some(Value::Object(x)), Some(Value::Object(y))) => x
                    .keys()
                    .chain(y.keys())
                    .find_map(|k| walk(format!("{path}.{k}"), x.get(k), y.get(k))),
                (Some(Value::Array(x)), Some(Value::Array(y))) if x.len() == y.len() => x
                    .iter()
                    .zip(y)
                    .enumerate()
                    .find_map(|(i, (p, q))| walk(format!("{path}[{i}]"), Some(p), Some(q))),
                _ if a == b => None,
                _ => Some(format!(
                    "{path}: {} vs {}",
                    a.map_or("missing".into(), |v| v
                        .to_string()
                        .chars()
                        .take(300)
                        .collect::<String>()),
                    b.map_or("missing".into(), |v| v
                        .to_string()
                        .chars()
                        .take(300)
                        .collect::<String>())
                )),
            }
        }
        walk(String::new(), a, b).unwrap_or_default()
    }
}
