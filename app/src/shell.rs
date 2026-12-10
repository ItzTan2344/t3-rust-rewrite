//! Thread shells, as ProjectionStore.readShellSnapshotRows + decodeShellSnapshot build them. The
//! row SQL is the original's, so the database chooses the same runs and messages.
//!
//! Unsupported stored payloads return `None` and the original answers the whole call.

use std::collections::{HashMap, HashSet};

use codec_rs::schema::date_time_utc;
use rusqlite::{Connection, Row};
use serde_json::{Value, json};

use crate::orchestration_schema::background_work::{
    Task, WorkItem, blocked_on_thread_wait, pending_tasks, provider_tasks,
};
use crate::orchestration_schema::{
    FailureClass, RuntimeRequestKind, WaitingCard, fork_run_ids, pending_runtime_request,
    provider_instance_id, shell_run_status, shell_thread, turn_item_failure,
};

// Mirror idleCompactionOf, including JavaScript trim whitespace.
fn is_idle_compaction_message(alias: &str) -> String {
    format!(
        "({alias}.role = 'user'
        AND lower(trim(json_extract({alias}.payload_json, '$.text'),
          char(9, 10, 11, 12, 13, 32, 160, 5760, 8192, 8193, 8194, 8195,
            8196, 8197, 8198, 8199, 8200, 8201, 8202, 8232, 8233, 8239, 8287, 12288, 65279)
        )) = '/compact'
        AND coalesce(json_array_length({alias}.payload_json, '$.attachments'), 0) = 0
        AND (
          json_extract({alias}.payload_json, '$.idleCompaction') IS NOT NULL
          OR (
            json_extract({alias}.payload_json, '$.createdBy') = 'agent'
            AND json_extract({alias}.payload_json, '$.creationSource') = 'server'
          )
        ))"
    )
}

fn is_silent_shell_run(run: &str) -> String {
    format!(
        "({run}.status <> 'failed'
        AND EXISTS (
          SELECT 1 FROM orchestration_v2_projection_messages prompt
          WHERE prompt.message_id = json_extract({run}.payload_json, '$.userMessageId')
            AND {}
        ) AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_turn_items compaction
          WHERE compaction.thread_id = {run}.thread_id AND compaction.run_id = {run}.run_id
            AND compaction.type = 'compaction'
            AND compaction.status = 'failed'
        ))",
        is_idle_compaction_message("prompt")
    )
}

pub(crate) fn presented_shell_run_id(thread_id: &str) -> String {
    format!(
        "(SELECT candidate.run_id
      FROM orchestration_v2_projection_runs candidate
      WHERE candidate.thread_id = {thread_id}
        AND NOT (
          candidate.status = 'queued'
          AND json_extract(candidate.payload_json, '$.queueHeld') IS 1
        )
        AND NOT (
          candidate.status = 'cancelled'
          AND json_extract(candidate.payload_json, '$.startedAt') IS NULL
          AND candidate.completed_at IS NOT NULL
          AND EXISTS (
            SELECT 1 FROM orchestration_v2_projection_runs earlier
            WHERE earlier.thread_id = candidate.thread_id
              AND earlier.ordinal < candidate.ordinal
              AND earlier.status <> 'queued'
              AND NOT {}
              AND (
                earlier.completed_at IS NULL
                OR julianday(earlier.completed_at) >= julianday(candidate.completed_at)
              )
          )
        )
        AND NOT {}
      ORDER BY candidate.ordinal DESC, candidate.run_id DESC
      LIMIT 1)",
        is_silent_shell_run("earlier"),
        is_silent_shell_run("candidate")
    )
}

fn is_background_wake_shell_run(run: &str) -> String {
    format!(
        "EXISTS (
        SELECT 1 FROM orchestration_v2_projection_messages wake
        WHERE wake.message_id = json_extract({run}.payload_json, '$.userMessageId')
          AND json_extract(wake.payload_json, '$.notification.source.kind')
            IN ('background_task', 'background_command', 'command', 'monitor')
          AND json_extract(wake.payload_json, '$.notification.source.work') IS NULL
          AND json_extract(wake.payload_json, '$.notification.outcome') = 'updated'
          AND json_extract(wake.payload_json, '$.delegatedCompletion') IS NULL
      ) AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_messages steer
        WHERE steer.run_id = {run}.run_id
          AND json_extract(steer.payload_json, '$.createdBy') = 'user'
      )"
    )
}

/// ProjectionStore selectShellThreadRows, with `where_sql` its options' filter.
fn shell_thread_rows_sql(where_sql: &str) -> String {
    let silent_r = is_silent_shell_run("r");
    let silent_later = is_silent_shell_run("later");
    let idle = is_idle_compaction_message("message");
    format!(
        r"SELECT
  t.thread_id,
  t.payload_json,
  t.fork_run_ids_json,
  CASE
    WHEN json_extract(t.payload_json, '$.forkedFrom.type') = 'run'
      AND json_extract(t.payload_json, '$.lineage.sideChat') IS NOT 1
      THEN json_extract(t.payload_json, '$.forkedFrom.threadId')
    ELSE NULL
  END AS forked_from_run_source_thread_id,
  presented.run_id AS latest_run_id,
  presented.status AS latest_run_status,
  presented.requested_at AS latest_run_requested_at,
  json_extract(presented.payload_json, '$.startedAt') AS latest_run_started_at,
  presented.completed_at AS latest_run_completed_at,
  EXISTS (
    SELECT 1 FROM orchestration_v2_projection_turn_items stop_request
      INDEXED BY orchestration_v2_projection_turn_items_stop_request_idx
    WHERE stop_request.thread_id = t.thread_id AND stop_request.run_id = presented.run_id
      AND stop_request.type = 'run_interrupt_request' AND stop_request.status <> 'cancelled'
  ) AS latest_run_stop_requested,
  {wake_presented} AS latest_run_background_wake,
  active.run_id AS active_run_id,
  active.status AS active_run_status,
  (
    SELECT r.status
    FROM orchestration_v2_projection_runs r
      INDEXED BY orchestration_v2_projection_runs_thread_status_idx
    WHERE r.thread_id = t.thread_id
      AND r.status IN ('preparing', 'starting', 'running', 'waiting')
      AND NOT {silent_r}
    ORDER BY r.ordinal DESC, r.run_id DESC
    LIMIT 1
  ) AS activity_run_status,
  (
    SELECT COALESCE(
      json_extract(r.payload_json, '$.workStartedAt'),
      json_extract(r.payload_json, '$.startedAt'),
      r.requested_at
    )
    FROM orchestration_v2_projection_runs r
      INDEXED BY orchestration_v2_projection_runs_thread_status_idx
    WHERE r.thread_id = t.thread_id
      AND r.status IN ('preparing', 'starting', 'running', 'waiting')
      AND NOT {silent_r}
    ORDER BY r.ordinal DESC, r.run_id DESC
    LIMIT 1
  ) AS activity_run_started_at,
  (
    SELECT json_extract(session.payload_json, '$.lastError')
    FROM orchestration_v2_projection_provider_session_bindings binding
    CROSS JOIN orchestration_v2_projection_provider_sessions session
      ON session.provider_session_id = binding.provider_session_id
    WHERE binding.thread_id = t.thread_id
      AND session.provider_instance_id = t.provider_instance_id
    ORDER BY session.updated_at DESC, session.provider_session_id DESC
    LIMIT 1
  ) AS last_error,
  (
    SELECT item.payload_json
    FROM orchestration_v2_projection_turn_items item
    WHERE presented.status = 'failed'
      AND item.thread_id = t.thread_id
      AND item.run_id = presented.run_id
      AND item.type = 'error' AND item.status = 'failed'
      AND item.node_id IS json_extract(presented.payload_json, '$.rootNodeId')
    ORDER BY item.updated_at DESC, item.ordinal DESC, item.turn_item_id DESC
    LIMIT 1
  ) AS terminal_failure_payload_json,
  blocked.run_id AS blocking_run_id,
  blocked.requested_at AS blocking_run_requested_at,
  json_extract(blocked.payload_json, '$.startedAt') AS blocking_run_started_at,
  blocked.completed_at AS blocking_run_completed_at,
  EXISTS (
    SELECT 1 FROM orchestration_v2_projection_turn_items stop_request
      INDEXED BY orchestration_v2_projection_turn_items_stop_request_idx
    WHERE stop_request.thread_id = t.thread_id AND stop_request.run_id = blocked.run_id
      AND stop_request.type = 'run_interrupt_request' AND stop_request.status <> 'cancelled'
  ) AS blocking_run_stop_requested,
  {wake_blocked} AS blocking_run_background_wake,
  (
    SELECT item.payload_json
    FROM orchestration_v2_projection_turn_items item
    WHERE item.thread_id = t.thread_id
      AND item.run_id = blocked.run_id
      AND item.type = 'error' AND item.status = 'failed'
      AND item.node_id IS json_extract(blocked.payload_json, '$.rootNodeId')
    ORDER BY item.updated_at DESC, item.ordinal DESC, item.turn_item_id DESC
    LIMIT 1
  ) AS blocking_failure_payload_json,
  (
    SELECT request.payload_json
    FROM orchestration_v2_projection_runtime_requests request
    WHERE request.thread_id = t.thread_id
      AND request.status = 'pending'
    ORDER BY (request.kind = 'user_input') ASC,
      request.created_at DESC, request.runtime_request_id DESC
    LIMIT 1
  ) AS pending_request_payload_json,
  (
    SELECT secret.payload_json
    FROM orchestration_v2_projection_runs r
      INDEXED BY orchestration_v2_projection_runs_thread_status_idx
    CROSS JOIN orchestration_v2_projection_turn_items secret
      INDEXED BY orchestration_v2_projection_turn_items_thread_run_idx
    WHERE r.thread_id = t.thread_id
      AND r.status IN ('preparing', 'starting', 'running', 'waiting')
      AND secret.thread_id = t.thread_id AND secret.run_id = r.run_id
      AND secret.type = 'secret_request' AND secret.status = 'waiting'
    ORDER BY secret.updated_at DESC, secret.turn_item_id DESC
    LIMIT 1
  ) AS pending_secret_request_payload_json,
  (
    SELECT link.payload_json
    FROM orchestration_v2_projection_turn_items link
      INDEXED BY orchestration_v2_projection_turn_items_waiting_link_idx
    WHERE link.thread_id = t.thread_id
      AND link.type = 'link_request' AND link.status = 'waiting'
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs later
        WHERE later.thread_id = t.thread_id AND later.status = 'completed'
          AND later.requested_at > COALESCE(
            json_extract(link.payload_json, '$.startedAt'), link.updated_at
          )
          AND NOT {silent_later}
      )
    ORDER BY link.updated_at DESC, link.turn_item_id DESC
    LIMIT 1
  ) AS pending_link_request_payload_json,
  (
    SELECT message.updated_at
    FROM orchestration_v2_projection_messages message
    WHERE message.thread_id = t.thread_id
      AND message.role = 'user'
      AND NOT {idle}
    ORDER BY message.updated_at DESC, message.message_id DESC
    LIMIT 1
  ) AS latest_user_message_at,
  (
    SELECT message.updated_at
    FROM orchestration_v2_projection_messages message
    WHERE message.thread_id = t.thread_id
      AND message.role = 'user'
      AND json_extract(message.payload_json, '$.createdBy') = 'user'
      AND json_extract(message.payload_json, '$.scheduledTaskId') IS NULL
      AND NOT {idle}
    ORDER BY message.updated_at DESC, message.message_id DESC
    LIMIT 1
  ) AS latest_user_authored_message_at,
  EXISTS (
    SELECT 1
    FROM orchestration_v2_projection_plans plan
    WHERE plan.thread_id = t.thread_id
      AND plan.kind = 'proposed_plan'
      AND plan.status = 'active'
  ) AS has_actionable_proposed_plan
FROM orchestration_v2_projection_threads t
LEFT JOIN orchestration_v2_projection_runs active ON active.run_id = (
  SELECT r.run_id
  FROM orchestration_v2_projection_runs r
    INDEXED BY orchestration_v2_projection_runs_thread_status_idx
  WHERE r.thread_id = t.thread_id
    AND r.status IN ('preparing', 'starting', 'running')
    AND NOT {silent_r}
  ORDER BY r.ordinal DESC, r.run_id DESC
  LIMIT 1
)
LEFT JOIN orchestration_v2_projection_runs presented
  ON presented.run_id = {presented}
LEFT JOIN orchestration_v2_projection_runs blocked ON blocked.run_id = (
  SELECT candidate.run_id
  FROM orchestration_v2_projection_runs candidate
  WHERE candidate.thread_id = t.thread_id
    AND candidate.status <> 'queued'
    AND NOT (
      candidate.status = 'cancelled'
      AND json_extract(candidate.payload_json, '$.startedAt') IS NULL
    )
  ORDER BY candidate.completed_at IS NULL DESC, candidate.completed_at DESC,
    candidate.ordinal DESC, candidate.run_id DESC
  LIMIT 1
) AND blocked.status = 'failed'
WHERE {where_sql}
ORDER BY t.updated_at ASC, t.thread_id ASC",
        wake_presented = is_background_wake_shell_run("presented"),
        wake_blocked = is_background_wake_shell_run("blocked"),
        presented = presented_shell_run_id("t.thread_id"),
    )
}

#[derive(Default)]
struct RunColumns {
    id: Option<String>,
    requested_at: Option<String>,
    started_at: Option<String>,
    completed_at: Option<String>,
    stop_requested: bool,
    background_wake: bool,
    failure_payload: Option<String>,
}

/// The shell-row columns Rust reads.
struct ShellRow {
    thread_id: String,
    payload_json: String,
    forked_from_run_source: Option<String>,
    fork_run_ids_json: Option<String>,
    latest_run_status: Option<String>,
    latest_run: RunColumns,
    blocking_run: RunColumns,
    active_run_id: Option<String>,
    active_run_status: Option<String>,
    activity_run_status: Option<String>,
    activity_run_started_at: Option<String>,
    last_error: Option<String>,
    pending_request_payload: Option<String>,
    waiting_card_payloads: [Option<String>; 2],
    latest_user_message_at: Option<String>,
    latest_user_authored_message_at: Option<String>,
    has_actionable_proposed_plan: bool,
}

/// A column the original reads as text or null; any other SQLite type fails its row decode.
fn text(row: &Row<'_>, name: &str) -> rusqlite::Result<Option<String>> {
    row.get(name)
}

fn shell_row(row: &Row<'_>) -> rusqlite::Result<ShellRow> {
    Ok(ShellRow {
        thread_id: row.get("thread_id")?,
        payload_json: row.get("payload_json")?,
        forked_from_run_source: text(row, "forked_from_run_source_thread_id")?,
        fork_run_ids_json: text(row, "fork_run_ids_json")?,
        latest_run_status: text(row, "latest_run_status")?,
        latest_run: RunColumns {
            id: text(row, "latest_run_id")?,
            requested_at: text(row, "latest_run_requested_at")?,
            started_at: text(row, "latest_run_started_at")?,
            completed_at: text(row, "latest_run_completed_at")?,
            stop_requested: row.get::<_, i64>("latest_run_stop_requested")? == 1,
            background_wake: row.get::<_, i64>("latest_run_background_wake")? == 1,
            failure_payload: text(row, "terminal_failure_payload_json")?,
        },
        blocking_run: RunColumns {
            id: text(row, "blocking_run_id")?,
            requested_at: text(row, "blocking_run_requested_at")?,
            started_at: text(row, "blocking_run_started_at")?,
            completed_at: text(row, "blocking_run_completed_at")?,
            stop_requested: row.get::<_, i64>("blocking_run_stop_requested")? == 1,
            background_wake: row.get::<_, i64>("blocking_run_background_wake")? == 1,
            failure_payload: text(row, "blocking_failure_payload_json")?,
        },
        active_run_id: text(row, "active_run_id")?,
        active_run_status: text(row, "active_run_status")?,
        activity_run_status: text(row, "activity_run_status")?,
        activity_run_started_at: text(row, "activity_run_started_at")?,
        last_error: text(row, "last_error")?,
        pending_request_payload: text(row, "pending_request_payload_json")?,
        waiting_card_payloads: [
            text(row, "pending_secret_request_payload_json")?,
            text(row, "pending_link_request_payload_json")?,
        ],
        latest_user_message_at: text(row, "latest_user_message_at")?,
        latest_user_authored_message_at: text(row, "latest_user_authored_message_at")?,
        has_actionable_proposed_plan: row.get::<_, i64>("has_actionable_proposed_plan")? == 1,
    })
}

/// ProjectionStore selectShellItemCounts: per thread, items less those of hidden runs.
const ITEM_COUNTS_SQL: &str = r"SELECT totals.thread_id,
  totals.item_count - COALESCE((
    SELECT SUM(CASE WHEN r.status = 'rolled_back' THEN counts.item_count ELSE (
      SELECT COUNT(*)
      FROM orchestration_v2_projection_turn_items held
      INDEXED BY orchestration_v2_projection_turn_items_queued_input_idx
      WHERE held.run_id = counts.run_key
        AND held.type = 'user_message'
        AND json_valid(held.payload_json)
        AND json_extract(held.payload_json, '$.inputIntent') = 'queued_turn'
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS started
          WHERE started.run_id = held.run_id
            AND started.status <> 'queued'
            AND json_extract(started.payload_json, '$.startedAt') IS NOT NULL
        )
    ) END)
    FROM orchestration_v2_projection_runs r
      INDEXED BY orchestration_v2_projection_runs_hidden_items_idx
    JOIN orchestration_v2_projection_turn_item_counts counts
      ON counts.thread_id = r.thread_id AND counts.run_key = r.run_id
    WHERE r.thread_id = totals.thread_id
      AND r.status IN ('rolled_back', 'queued', 'cancelled')
  ), 0) AS item_count,
  COALESCE((
    SELECT runless.item_count
    FROM orchestration_v2_projection_turn_item_counts runless
    WHERE runless.thread_id = totals.thread_id AND runless.run_key = ''
  ), 0) AS runless_item_count
FROM orchestration_v2_projection_thread_item_counts totals
WHERE totals.thread_id IN (SELECT value FROM json_each(?1))";

/// ProjectionStore selectShellRunRows and selectShellRunItemCounts for fork sources.
const FORK_RUNS_SQL: &str = r"SELECT run.thread_id, run.run_id, run.ordinal,
  CASE WHEN run.status = 'rolled_back' THEN run.completed_at END,
  COALESCE(per_run.item_count - CASE
    WHEN run.status IN ('queued', 'cancelled')
      OR (run.status = 'rolled_back' AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_run_attempts AS attempt
        WHERE attempt.run_id = run.run_id AND attempt.status = 'cancelled'
      ))
    THEN (
      SELECT COUNT(*)
      FROM orchestration_v2_projection_turn_items AS held
        INDEXED BY orchestration_v2_projection_turn_items_queued_input_idx
      WHERE held.run_id = run.run_id
        AND held.type = 'user_message'
        AND json_valid(held.payload_json)
        AND json_extract(held.payload_json, '$.inputIntent') = 'queued_turn'
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS started
          WHERE started.run_id = held.run_id
            AND started.status <> 'queued'
            AND json_extract(started.payload_json, '$.startedAt') IS NOT NULL
        )
    ) ELSE 0 END, 0)
FROM orchestration_v2_projection_runs run
LEFT JOIN orchestration_v2_projection_turn_item_counts per_run
  ON per_run.thread_id = run.thread_id AND per_run.run_key = run.run_id
WHERE run.thread_id IN (SELECT value FROM json_each(?1))";

const PROVIDER_THREADS_SQL: &str = r"SELECT thread_id, payload_json
FROM orchestration_v2_projection_provider_threads
WHERE thread_id IN (SELECT value FROM json_each(?1))";

/// ProjectionStore selectShellPendingTurnItemRows, including delivery owed by app-owned tasks.
const PENDING_TURN_ITEMS_SQL: &str = r"SELECT i.thread_id, i.payload_json, p.provider_instance_id
FROM orchestration_v2_projection_turn_items i
  INDEXED BY orchestration_v2_projection_turn_items_shell_pending_idx
LEFT JOIN orchestration_v2_projection_provider_threads p ON p.provider_thread_id = i.provider_thread_id
LEFT JOIN orchestration_v2_projection_runs r
  ON r.run_id = i.run_id
WHERE i.type IN ('command_execution', 'dynamic_tool', 'subagent')
  AND i.status NOT IN ('completed', 'interrupted', 'failed', 'cancelled')
  AND (i.run_id IS NULL OR r.status <> 'rolled_back')
  AND i.thread_id IN (SELECT value FROM json_each(?1))
UNION ALL
SELECT i.thread_id, json_set(i.payload_json, '$.status', 'waiting'), NULL
FROM orchestration_v2_projection_subagents task
  INDEXED BY orchestration_v2_projection_subagents_settled_idx
CROSS JOIN orchestration_v2_projection_runs r ON r.run_id = task.run_id
CROSS JOIN orchestration_v2_projection_turn_items i
  INDEXED BY orchestration_v2_projection_turn_items_node_ordinal_idx
  ON i.node_id = task.subagent_id AND i.thread_id = task.thread_id AND i.type = 'subagent'
WHERE task.status IN ('completed', 'interrupted', 'failed', 'cancelled')
  AND r.status <> 'rolled_back'
  AND task.completion_delivery_state IN ('claimed', 'pending')
  AND task.origin = 'app_owned'
  AND task.thread_id IN (SELECT value FROM json_each(?1))
  AND i.status IN ('completed', 'interrupted', 'failed', 'cancelled')
  AND json_extract(r.payload_json, '$.delegatedCompletion.disposition') = 'open'
  AND json_extract(r.payload_json, '$.delegatedCompletion.delivery.messageId') IS NOT NULL
UNION ALL
SELECT i.thread_id, i.payload_json, NULL
FROM orchestration_v2_projection_turn_items i
WHERE i.run_id IN (SELECT value FROM json_each(?2))
  AND i.type IN ('file_change', 'file_search', 'web_search', 'compaction')
  AND i.status IN ('running', 'waiting')";

/// OrchestrationEventStore.latestApplicationSequence: what loadShellSnapshotParts answers with.
pub(crate) const SEQUENCE_SQL: &str = r"SELECT MAX(sequence) FROM orchestration_events
  INDEXED BY idx_orchestration_events_application_high_water
WHERE aggregate_kind = 'project'
  OR (application_event_version = 2 AND aggregate_kind = 'thread')";

/// DateTimeUtc decoded and encoded again, as the original's shell carries it.
fn iso(text: &str) -> Option<String> {
    let millis = date_time_utc::deserialize(Value::String(text.to_string())).ok()?;
    match date_time_utc::serialize(&millis, serde_json::value::Serializer).ok()? {
        Value::String(text) => Some(text),
        _ => None,
    }
}

fn iso_or_null(text: Option<&str>) -> Option<Value> {
    Some(match text {
        None => Value::Null,
        Some(text) => Value::String(iso(text)?),
    })
}

struct ProviderThread {
    id: String,
    app_thread_id: Option<String>,
    owner_node_id: Option<String>,
    created_at: i64,
    provider_instance_id: String,
    pending_tasks: Vec<Task>,
    goal: Value,
}

fn provider_thread(payload: &str) -> Option<ProviderThread> {
    let value: Value = serde_json::from_str(payload).ok()?;
    let thread = value.as_object()?;
    let nullable = |key: &str| match thread.get(key) {
        Some(Value::String(text)) => Some(Some(text.clone())),
        Some(Value::Null) => Some(None),
        _ => None,
    };
    Some(ProviderThread {
        id: thread.get("id")?.as_str()?.to_string(),
        app_thread_id: nullable("appThreadId")?,
        owner_node_id: nullable("ownerNodeId")?,
        created_at: date_time_utc::deserialize(thread.get("createdAt")?.clone()).ok()?,
        provider_instance_id: provider_instance_id(thread.get("providerInstanceId")?)?,
        pending_tasks: provider_tasks(thread.get("pendingBackgroundTasks"))?,
        goal: thread.get("goal").cloned().unwrap_or(Value::Null),
    })
}

/// providerInstanceHistoryForShell: instances of the thread's own provider threads, oldest first.
fn provider_instance_history(thread_id: &str, threads: &[ProviderThread]) -> Option<Value> {
    let mut own: Vec<&ProviderThread> = threads
        .iter()
        .filter(|t| t.app_thread_id.as_deref() == Some(thread_id) && t.owner_node_id.is_none())
        .collect();
    own.sort_by_key(|t| t.created_at);
    // shortcut: the original breaks createdAt ties with localeCompare; Rust leaves ties to it.
    if own
        .windows(2)
        .any(|w| w[0].created_at == w[1].created_at && w[0].id != w[1].id)
    {
        return None;
    }
    let mut history: Vec<&str> = Vec::new();
    for t in own {
        if !history.contains(&t.provider_instance_id.as_str()) {
            history.push(&t.provider_instance_id);
        }
    }
    Some(json!(history))
}

/// shellThreadStateFromRow + shellFromState for a thread Rust can build (see the module note).
fn shell(
    row: &ShellRow,
    item_count: i64,
    provider_threads: &[ProviderThread],
    pending_items: &[WorkItem],
) -> Option<Value> {
    let (mut shell, watches) = shell_thread(&row.payload_json)?;
    let id = shell.get("id")?.as_str()?;
    if id != row.thread_id {
        return None;
    }
    let provider_history = provider_instance_history(id, provider_threads)?;
    let active_provider_thread_id = shell.get("activeProviderThreadId")?.as_str();
    let activity_run_status = match row.activity_run_status.as_deref() {
        Some(s @ ("preparing" | "starting" | "running" | "waiting")) => json!(s),
        _ => Value::Null,
    };
    let goal = provider_threads
        .iter()
        .find(|t| active_provider_thread_id == Some(t.id.as_str()))
        .map_or(Value::Null, |t| t.goal.clone());

    let mut run = &row.latest_run;
    let mut status = shell_run_status(row.latest_run_status.as_deref());
    let mut failure = match run.failure_payload.as_deref() {
        Some(payload) => Some(turn_item_failure(payload)?),
        None => None,
    };
    if let Some(payload) = row.blocking_run.failure_payload.as_deref() {
        let blocking_failure = turn_item_failure(payload)?;
        if blocking_failure.class == FailureClass::UsageLimit
            && row
                .last_error
                .as_ref()
                .is_none_or(|error| *error == blocking_failure.message)
        {
            run = &row.blocking_run;
            status = "failed";
            failure = Some(blocking_failure);
        }
    }
    let last_error = row
        .last_error
        .as_deref()
        .or_else(|| failure.as_ref().map(|f| f.message.as_str()));
    let current_failure = failure
        .as_ref()
        .filter(|f| Some(f.message.as_str()) == last_error);

    let pending_tasks = pending_tasks(
        row.active_run_id.is_some(),
        run.id.as_ref().map(|_| status),
        provider_threads
            .iter()
            .filter(|thread| active_provider_thread_id.is_none_or(|id| id == thread.id))
            .map(|thread| {
                (
                    thread.provider_instance_id.as_str(),
                    thread.pending_tasks.as_slice(),
                )
            }),
        pending_items,
        watches,
    );
    let mut put = |key: &str, value: Value| {
        shell.insert(key.to_string(), value);
    };
    put("latestRunId", json!(run.id));
    put(
        "latestRunRequestedAt",
        iso_or_null(run.requested_at.as_deref())?,
    );
    put(
        "latestRunStartedAt",
        iso_or_null(run.started_at.as_deref())?,
    );
    put(
        "latestRunCompletedAt",
        iso_or_null(run.completed_at.as_deref())?,
    );
    put("latestRunStopRequested", json!(run.stop_requested));
    put("latestRunBackgroundWake", json!(run.background_wake));
    put("activeRunId", json!(row.active_run_id));
    let active_running_id = row
        .active_run_id
        .as_deref()
        .filter(|_| row.active_run_status.as_deref() == Some("running"));
    put(
        "blockedOnThreadWait",
        json!(blocked_on_thread_wait(active_running_id, pending_items)),
    );
    put("activityRunStatus", activity_run_status);
    put(
        "activityRunStartedAt",
        iso_or_null(row.activity_run_started_at.as_deref())?,
    );
    put("status", json!(status));
    put("lastError", json!(last_error));
    put("lastErrorClass", json!(current_failure.map(|f| &f.class)));
    put(
        "lastErrorCode",
        json!(current_failure.and_then(|f| f.code())),
    );
    put(
        "usageLimitResetAt",
        json!(
            current_failure
                .filter(|f| f.class == FailureClass::UsageLimit)
                .and_then(|f| f.reset_at.as_deref())
        ),
    );
    let mut pending = match row.pending_request_payload.as_deref() {
        Some(payload) => Some(pending_runtime_request(payload)?),
        None => None,
    };
    let last_user_message_at = match row.latest_user_authored_message_at.as_ref() {
        Some(at) => Some(date_time_utc::deserialize(Value::String(at.clone())).ok()?),
        None => None,
    };
    let mut latest_card: Option<WaitingCard> = None;
    for payload in row.waiting_card_payloads.iter().flatten() {
        let card = WaitingCard::decode(payload)?;
        // The original picks the secret card first when both update times match.
        if card.still_asks(last_user_message_at)
            && latest_card
                .as_ref()
                .is_none_or(|latest| latest.updated_at() < card.updated_at())
        {
            latest_card = Some(card);
        }
    }
    if let Some(card) = latest_card.and_then(WaitingCard::into_summary)
        && pending.as_ref().is_none_or(|request| {
            matches!(request.kind, RuntimeRequestKind::UserInput)
                && request.created_at <= card.created_at
        })
    {
        pending = Some(card);
    }
    put("pendingRuntimeRequest", serde_json::to_value(pending).ok()?);
    put("pendingGuestMessageCount", json!(0));
    put("latestVisibleMessage", Value::Null);
    put(
        "latestUserMessageAt",
        iso_or_null(row.latest_user_message_at.as_deref())?,
    );
    put(
        "latestUserAuthoredMessageAt",
        iso_or_null(row.latest_user_authored_message_at.as_deref())?,
    );
    put(
        "hasActionableProposedPlan",
        json!(row.has_actionable_proposed_plan),
    );
    put("pendingBackgroundTasks", pending_tasks);
    put("providerInstanceHistory", provider_history);
    put("goal", goal);
    put("itemCount", json!(item_count));
    put("visibleItemCount", json!(item_count));
    Some(Value::Object(shell))
}

struct ForkRun {
    id: String,
    ordinal: i64,
    rolled_back_at: Option<i64>,
    item_count: i64,
}

struct ShellState {
    shell: Value,
    source_id: Option<String>,
    inherited_run_ids: Option<HashSet<String>>,
    runless_item_count: i64,
}

/// Walk the fork chain once, adding the parent's eligible runs and the fork marker at each edge.
fn inherited_item_count(
    thread_id: &str,
    states: &HashMap<&str, ShellState>,
    runs: &HashMap<String, Vec<ForkRun>>,
) -> Option<i64> {
    let mut state = states.get(thread_id)?;
    let mut seen = HashSet::new();
    let mut count = 0;
    while let Some(source_id) = state.source_id.as_deref() {
        if !seen.insert(state.shell["id"].as_str()?) {
            break;
        }
        let Some(source) = states.get(source_id) else {
            break;
        };
        let run_id = state.shell["forkedFrom"]["runId"].as_str()?;
        if let Some(source_runs) = runs.get(source_id)
            && let Some(anchor) = source_runs.iter().find(|run| run.id == run_id)
        {
            let created_at = date_time_utc::deserialize(&state.shell["createdAt"]).ok()?;
            if source.shell["historyOrigin"] == "v1_import" {
                count += source.runless_item_count;
            }
            for run in source_runs {
                if run.ordinal <= anchor.ordinal
                    && state.inherited_run_ids.as_ref().map_or_else(
                        || run.rolled_back_at.is_none_or(|at| at >= created_at),
                        |ids| ids.contains(&run.id),
                    )
                {
                    count += run.item_count;
                }
            }
        }
        count += 1;
        state = source;
    }
    Some(count)
}

/// Shells of the threads `where_sql` selects, with `params` bound from ?1, and the snapshot
/// sequence, read in one transaction as loadShellSnapshotParts does.
fn snapshot<T>(
    db: &Connection,
    where_sql: &str,
    params: &[&dyn rusqlite::ToSql],
    also_read: impl FnOnce(&Connection) -> Option<T>,
) -> Option<(i64, Vec<Value>, T)> {
    let tx = db.unchecked_transaction().ok()?;
    let mut rows = tx
        .prepare(&shell_thread_rows_sql(where_sql))
        .ok()?
        .query_map(params, shell_row)
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let target_count = rows.len();
    let mut requested: HashSet<_> = rows.iter().map(|r| r.thread_id.clone()).collect();
    let mut start = 0;
    loop {
        let sources: Vec<_> = rows[start..]
            .iter()
            .filter_map(|r| r.forked_from_run_source.as_ref())
            .filter(|id| requested.insert((*id).clone()))
            .collect();
        if sources.is_empty() {
            break;
        }
        let sources = json!(sources).to_string();
        start = rows.len();
        rows.extend(
            tx.prepare(&shell_thread_rows_sql(
                "t.thread_id IN (SELECT value FROM json_each(?1))",
            ))
            .ok()?
            .query_map([sources], shell_row)
            .ok()?
            .collect::<Result<Vec<_>, _>>()
            .ok()?,
        );
    }
    let ids = json!(
        rows.iter()
            .map(|r| r.thread_id.as_str())
            .collect::<Vec<_>>()
    )
    .to_string();
    let running = json!(
        rows.iter()
            .filter(|r| r.active_run_status.as_deref() == Some("running"))
            .filter_map(|r| r.active_run_id.as_deref())
            .collect::<Vec<_>>()
    )
    .to_string();
    let counts: HashMap<String, (i64, i64)> = tx
        .prepare(ITEM_COUNTS_SQL)
        .ok()?
        .query_map([&ids], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?))))
        .ok()?
        .collect::<Result<_, _>>()
        .ok()?;
    let mut provider_threads: HashMap<String, Vec<ProviderThread>> = HashMap::new();
    for (thread_id, payload) in tx
        .prepare(PROVIDER_THREADS_SQL)
        .ok()?
        .query_map([&ids], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?
    {
        provider_threads
            .entry(thread_id)
            .or_default()
            .push(provider_thread(&payload)?);
    }
    let mut pending_items: HashMap<String, Vec<WorkItem>> = HashMap::new();
    {
        let mut stmt = tx.prepare(PENDING_TURN_ITEMS_SQL).ok()?;
        let mut items = stmt.query([&ids, &running]).ok()?;
        while let Some(item) = items.next().ok()? {
            pending_items
                .entry(item.get(0).ok()?)
                .or_default()
                .push(WorkItem::decode(
                    &item.get::<_, String>(1).ok()?,
                    item.get(2).ok()?,
                )?);
        }
    }
    let source_ids: HashSet<_> = rows
        .iter()
        .filter_map(|r| r.forked_from_run_source.as_deref())
        .collect();
    let mut runs: HashMap<String, Vec<ForkRun>> = HashMap::new();
    if !source_ids.is_empty() {
        let mut stmt = tx.prepare(FORK_RUNS_SQL).ok()?;
        let mut run_rows = stmt.query([json!(source_ids).to_string()]).ok()?;
        while let Some(run) = run_rows.next().ok()? {
            let rolled_back_at = match run.get::<_, Option<String>>(3).ok()? {
                Some(at) => Some(date_time_utc::deserialize(Value::String(at)).ok()?),
                None => None,
            };
            runs.entry(run.get(0).ok()?).or_default().push(ForkRun {
                id: run.get(1).ok()?,
                ordinal: run.get(2).ok()?,
                rolled_back_at,
                item_count: run.get(4).ok()?,
            });
        }
    }
    let sequence: Option<i64> = tx.query_row(SEQUENCE_SQL, [], |r| r.get(0)).ok()?;
    let also = also_read(&tx)?;
    tx.commit().ok()?;
    let states = rows
        .iter()
        .map(|row| {
            let (item_count, runless_item_count) =
                counts.get(&row.thread_id).copied().unwrap_or_default();
            let shell = shell(
                row,
                item_count,
                provider_threads
                    .get(&row.thread_id)
                    .map_or(&[][..], Vec::as_slice),
                pending_items.get(&row.thread_id).map_or(&[], Vec::as_slice),
            )?;
            let inherited_run_ids = match &row.fork_run_ids_json {
                Some(ids) => Some(fork_run_ids(ids)?),
                None => None,
            };
            let source_id =
                if shell["forkedFrom"]["type"] == "run" && shell["lineage"]["sideChat"] != true {
                    Some(shell["forkedFrom"]["threadId"].as_str()?)
                } else {
                    None
                };
            if source_id != row.forked_from_run_source.as_deref() {
                return None;
            }
            Some((
                row.thread_id.as_str(),
                ShellState {
                    shell,
                    source_id: row.forked_from_run_source.clone(),
                    inherited_run_ids,
                    runless_item_count,
                },
            ))
        })
        .collect::<Option<HashMap<_, _>>>()?;
    let targets = &rows[..target_count];
    let inherited_counts = targets
        .iter()
        .map(|row| inherited_item_count(&row.thread_id, &states, &runs))
        .collect::<Option<Vec<_>>>()?;
    let mut states = states;
    let shells = targets
        .iter()
        .zip(inherited_counts)
        .map(|(row, inherited)| {
            let mut shell = states.remove(row.thread_id.as_str())?.shell;
            shell["visibleItemCount"] = json!(shell["itemCount"].as_i64()? + inherited);
            Some(shell)
        })
        .collect::<Option<Vec<_>>>()?;
    Some((sequence.unwrap_or(0), shells, also))
}

/// ws.ts getThreadFamily: readOmittableShellRows({ location: "active", familyOf }).
pub fn thread_family(db: &Connection, thread_id: &str) -> Option<Value> {
    let (sequence, shells, ()) = snapshot(
        db,
        "t.deleted_at IS NULL AND t.archived_at IS NULL AND CASE WHEN json_valid(t.payload_json)
            THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END = (
            SELECT json_extract(member.payload_json, '$.lineage.rootThreadId')
            FROM orchestration_v2_projection_threads member
            WHERE member.thread_id = ?1)",
        &[&thread_id],
        |_| Some(()),
    )?;
    let (active, archived): (Vec<Value>, Vec<Value>) = shells
        .into_iter()
        .partition(|shell| shell["archivedAt"].is_null());
    Some(json!({
        "snapshotSequence": sequence,
        "threads": active.into_iter().chain(archived).collect::<Vec<_>>(),
    }))
}

/// ShellStream.loadOlderSettledThreadsPage over the given ids: their active shells in that order
/// and the snapshot sequence, read in one transaction.
pub fn older_settled_page(db: &Connection, thread_ids: &[String]) -> Option<(i64, Vec<Value>)> {
    let ids = json!(thread_ids).to_string();
    let (sequence, mut shells, ()) = snapshot(
        db,
        "t.deleted_at IS NULL AND t.archived_at IS NULL
            AND t.thread_id IN (SELECT value FROM json_each(?1))",
        &[&ids],
        |_| Some(()),
    )?;
    let order: HashMap<&str, usize> = thread_ids
        .iter()
        .enumerate()
        .map(|(index, id)| (id.as_str(), index))
        .collect();
    shells.sort_by_key(|shell| shell["id"].as_str().and_then(|id| order.get(id).copied()));
    Some((sequence, shells))
}

/// Sequence, active thread shells, projects, remote-task parent ids.
pub type ActiveSnapshot = (i64, Vec<Value>, Vec<Value>, HashSet<String>);

/// What ws.ts subscribeShell's first snapshot reads in one transaction: the sequence, every active
/// thread shell, the live projects, and the threads that delegated a task to a linked environment
/// (ProjectionStore.listActiveShellIndex `has_remote_tasks`).
// shortcut: decodes every active shell, where the original reads only the index's candidates when
// trimming; same snapshot, slower on very large stores. Read the index first if that shows up.
pub fn active_snapshot(db: &Connection) -> Option<ActiveSnapshot> {
    let (sequence, shells, (projects, remote)) = snapshot(
        db,
        "t.deleted_at IS NULL AND t.archived_at IS NULL",
        &[],
        |tx| {
            let remote = tx
                .prepare(
                    "SELECT subagent.thread_id FROM orchestration_v2_projection_subagents subagent
                     WHERE subagent.origin = 'app_owned'
                       AND subagent.child_thread_id IS NULL
                       AND json_type(subagent.payload_json, '$.remoteChild') = 'object'",
                )
                .ok()?
                .query_map([], |r| r.get::<_, String>(0))
                .ok()?
                .collect::<Result<HashSet<_>, _>>()
                .ok()?;
            Some((crate::project_shell::list_shells(tx)?, remote))
        },
    )?;
    Some((sequence, shells, projects, remote))
}

/// ProjectionStore.getThreadShell for each id: the shell of every thread not deleted, archived
/// or not. Missing ids have no shell.
pub fn thread_shells(db: &Connection, thread_ids: &[String]) -> Option<Vec<Value>> {
    let ids = json!(thread_ids).to_string();
    let (_, shells, ()) = snapshot(
        db,
        "t.deleted_at IS NULL AND t.thread_id IN (SELECT value FROM json_each(?1))",
        &[&ids],
        |_| Some(()),
    )?;
    Some(shells)
}

/// ws.ts getOrchestrationV2ArchivedShellSnapshot before enrichment: archived thread shells and
/// every live project, read in one transaction.
pub fn archived_snapshot(db: &Connection) -> Option<Value> {
    let (sequence, shells, projects) = snapshot(
        db,
        "t.deleted_at IS NULL AND t.archived_at IS NOT NULL",
        &[],
        crate::project_shell::list_shells,
    )?;
    Some(json!({
        // ProjectionStore.ts ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION.
        "schemaVersion": 2,
        "snapshotSequence": sequence,
        "projects": projects,
        "threads": shells,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(payload: Value) -> ShellRow {
        ShellRow {
            thread_id: "t".into(),
            payload_json: payload.to_string(),
            forked_from_run_source: None,
            fork_run_ids_json: None,
            latest_run_status: None,
            latest_run: RunColumns::default(),
            blocking_run: RunColumns::default(),
            active_run_id: None,
            active_run_status: None,
            activity_run_status: Some("queued".into()),
            activity_run_started_at: None,
            last_error: Some("boom".into()),
            pending_request_payload: None,
            waiting_card_payloads: [None, None],
            latest_user_message_at: Some("2026-12-07T01:02:03Z".into()),
            latest_user_authored_message_at: None,
            has_actionable_proposed_plan: false,
        }
    }

    fn thread() -> Value {
        json!({
            "createdBy": "user", "creationSource": "web", "id": "t", "projectId": "p",
            "title": "T", "providerInstanceId": "codex",
            "modelSelection": { "provider": "codex", "model": " model ", "options": null },
            "runtimeMode": "full-access", "interactionMode": "default", "branch": null,
            "worktreePath": null, "activeProviderThreadId": null,
            "lineage": { "parentThreadId": null, "relationshipToParent": null, "rootThreadId": "t" },
            "forkedFrom": null, "createdAt": "2026-12-07T00:00:00.000Z",
            "updatedAt": "2026-12-07T00:00:00.000Z", "archivedAt": null, "deletedAt": null,
            "tags": [],
        })
    }

    #[test]
    fn builds_plain_threads_and_leaves_the_rest_to_the_original() {
        let shell = shell(&row(thread()), 4, &[], &[]).unwrap();
        assert_eq!(shell["status"], "idle");
        assert_eq!(shell["activityRunStatus"], Value::Null); // only active statuses show
        assert_eq!(shell["lastError"], "boom");
        assert_eq!(shell["latestUserMessageAt"], "2026-12-07T01:02:03.000Z");
        assert_eq!(shell["visibleItemCount"], 4);
        assert_eq!(shell["settledAt"], Value::Null); // decoding default
        assert_eq!(
            shell["modelSelection"],
            json!({"instanceId": "codex", "model": "model"})
        );
        assert!(shell.get("tags").is_none()); // empty tags are left out

        let mut old = thread();
        old["tags"] = json!([1]);
        assert!(
            super::shell(&row(old), 0, &[], &[])
                .unwrap()
                .get("tags")
                .is_none()
        );
        let mut missing_date = thread();
        missing_date.as_object_mut().unwrap().remove("archivedAt");
        assert!(super::shell(&row(missing_date), 0, &[], &[]).is_none());

        let mut needs = row(thread());
        needs.waiting_card_payloads[0] = Some("{}".into());
        assert!(super::shell(&needs, 0, &[], &[]).is_none());
        for (key, value) in [
            ("forkedFrom", json!({ "type": "node" })),
            ("pullRequests", json!([{}])),
            ("linkedPullRequest", json!({})),
            ("createdAt", json!("not a date")),
        ] {
            let mut payload = thread();
            payload[key] = value;
            assert!(super::shell(&row(payload), 0, &[], &[]).is_none(), "{key}");
        }
        assert_eq!(shell_run_status(Some("weird")), "failed");
    }

    #[test]
    fn fork_shells_decode_each_source_kind() {
        for source in [
            json!({"type": "node", "nodeId": "node"}),
            json!({"type": "provider_thread", "providerThreadId": "provider", "providerTurnId": "turn"}),
            json!({"type": "run", "threadId": "parent", "runId": "anchor"}),
        ] {
            let mut payload = thread();
            payload["forkedFrom"] = source.clone();
            let shell = shell(&row(payload), 4, &[], &[]).unwrap();
            assert_eq!(shell["forkedFrom"], source);
        }
    }

    #[test]
    fn shell_summarizes_pending_requests_and_defers_invalid_payloads() {
        let mut row = row(thread());
        let mut request = json!({
            "id": " request ",
            "nodeId": "node",
            "providerTurnId": null,
            "nativeRequestRef": {
                "driver": "acpRegistry", "nativeId": "1", "strength": "strong", "ordinal": 0,
            },
            "kind": "permission",
            "status": "pending",
            "responseCapability": {
                "type": "live", "providerSessionId": "session", "supportsFeedback": false,
            },
            "createdAt": "2026-12-07T01:02:03+01:00",
            "resolvedAt": null,
        });
        let expected = json!({
            "id": "request", "kind": "permission", "createdAt": "2026-12-07T00:02:03.000Z",
            "blocking": true,
        });
        row.pending_request_payload = Some(request.to_string());
        assert_eq!(
            shell(&row, 0, &[], &[]).unwrap()["pendingRuntimeRequest"],
            expected
        );

        request["kind"] = json!("user_input");
        request["responseCapability"] = json!({"type": "message"});
        row.pending_request_payload = Some(request.to_string());
        let summary = &shell(&row, 0, &[], &[]).unwrap()["pendingRuntimeRequest"];
        assert_eq!(summary["kind"], "user_input");
        assert_eq!(summary["blocking"], false);

        request["nativeRequestRef"]["ordinal"] = json!(-1);
        row.pending_request_payload = Some(request.to_string());
        assert!(shell(&row, 0, &[], &[]).is_none());
    }

    #[test]
    fn waiting_cards_follow_shell_request_precedence() {
        let mut row = row(thread());
        let mut secret = json!({
            "type": "secret_request", "id": "secret", "threadId": "t",
            "runId": "r", "nodeId": "node", "providerThreadId": null,
            "providerTurnId": null, "nativeItemRef": null, "parentItemId": null,
            "ordinal": 0, "status": "waiting", "title": null, "completedAt": null,
            "startedAt": null, "updatedAt": "2026-12-07T00:03:00Z",
            "label": "Example", "reason": "Fixture", "secretStatus": "pending",
            "fields": [{"name": "example", "label": "Example", "secret": true}],
        });
        let mut link = secret.clone();
        link["type"] = json!("link_request");
        link["id"] = json!("link");
        link["linkStatus"] = json!("pending");
        link["requestedAccess"] = json!("read-only");
        link["startedAt"] = json!("2026-12-07T01:02:00+01:00");
        let summary =
            |row: &ShellRow| shell(row, 0, &[], &[]).unwrap()["pendingRuntimeRequest"].take();

        row.waiting_card_payloads = [Some(secret.to_string()), Some(link.to_string())];
        assert_eq!(summary(&row)["id"], "secret");

        link["updatedAt"] = json!("2026-12-07T00:04:00Z");
        row.waiting_card_payloads[1] = Some(link.to_string());
        row.latest_user_authored_message_at = Some("2026-12-07T00:02:00Z".into());
        assert_eq!(
            summary(&row),
            json!({
                "id": "link", "kind": "user_input", "createdAt": "2026-12-07T00:02:00.000Z",
                "blocking": true, "userOnly": true,
            })
        );
        row.latest_user_authored_message_at = Some("2026-12-07T00:02:01Z".into());
        assert_eq!(summary(&row)["id"], "secret");

        let mut request = json!({
            "id": "provider", "nodeId": "node", "providerTurnId": null, "nativeRequestRef": null,
            "kind": "user_input", "status": "pending", "responseCapability": {"type": "message"},
            "createdAt": "2026-12-07T00:03:01Z", "resolvedAt": null,
        });
        row.pending_request_payload = Some(request.to_string());
        assert_eq!(summary(&row)["id"], "provider");
        request["createdAt"] = json!("2026-12-07T00:03:00Z");
        row.pending_request_payload = Some(request.to_string());
        assert_eq!(summary(&row)["id"], "secret");
        request["kind"] = json!("permission");
        row.pending_request_payload = Some(request.to_string());
        assert_eq!(summary(&row)["id"], "provider");

        row.pending_request_payload = None;
        row.latest_user_authored_message_at = None;
        link["nodeId"] = Value::Null;
        row.waiting_card_payloads[1] = Some(link.to_string());
        assert_eq!(summary(&row), Value::Null);
        secret["fields"][0]["name"] = json!(" ");
        row.waiting_card_payloads[0] = Some(secret.to_string());
        assert!(shell(&row, 0, &[], &[]).is_none());
    }

    fn work_item(fields: Value, owner: Option<&str>) -> WorkItem {
        let mut payload = json!({
            "id": "item", "threadId": "t", "runId": "run", "nodeId": "node",
            "providerThreadId": null, "providerTurnId": null, "nativeItemRef": null,
            "parentItemId": null, "ordinal": 1, "status": "running", "title": null,
            "startedAt": null, "completedAt": null, "updatedAt": "2026-12-07T00:00:00Z",
        });
        payload
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        WorkItem::decode(&payload.to_string(), owner.map(str::to_owned)).unwrap()
    }

    #[test]
    fn settled_shell_combines_provider_work_turn_items_and_watches() {
        let mut payload = thread();
        payload["activeProviderThreadId"] = json!("active");
        let watch = json!({
            "startedAt": "t", "headSha": null, "failedChecks": [], "passed": true,
            "remarksThrough": "t", "remarkIds": [], "conflicting": false, "wakes": 0,
            "checksPending": false,
        });
        let link = json!({
            "host": "GitHub.COM", "repository": "Owner/Repository", "number": 12, "url": "web",
            "source": "manual", "linkedAt": "t", "snapshot": null, "stack": null, "watch": watch,
        });
        let mut merge_watch = link.clone();
        merge_watch["number"] = json!(13);
        merge_watch["watch"]["until"] = json!("merged");
        let mut dismissed = link.clone();
        dismissed["number"] = json!(14);
        dismissed["source"] = json!("stack-dismissed");
        payload["pullRequests"] = json!([link, merge_watch, dismissed]);
        let provider = |id, time, tasks| {
            provider_thread(
                &json!({
                    "id": id, "appThreadId": "t", "ownerNodeId": null, "createdAt": time,
                    "providerInstanceId": "claudeCode", "pendingBackgroundTasks": tasks,
                })
                .to_string(),
            )
            .unwrap()
        };
        let providers = [
            provider(
                "old",
                "2026-12-07T00:00:00Z",
                json!([{"taskId": "old", "kind": "command"}]),
            ),
            provider(
                "active",
                "2026-12-07T00:01:00Z",
                json!([
                    {"taskId": "native", "kind": "subagent", "description": " child ", "childThreadId": "child"},
                    {"taskId": "pull-request-watch:github.com/owner/repository#12", "kind": "command"},
                    {"taskId": "future", "kind": "future", "command": "drop", "parentTaskId": "native"},
                ]),
            ),
        ];
        let items = [
            work_item(
                json!({
                    "id": "monitor", "type": "command_execution", "input": " example ", "monitor": true,
                }),
                None,
            ),
            work_item(
                json!({
                    "id": "dedup", "type": "subagent", "subagentId": "first-task", "origin": "app_owned",
                    "driver": "codex", "providerInstanceId": "codex", "childThreadId": "child",
                    "prompt": "Already captured", "result": null,
                }),
                Some("codex"),
            ),
            work_item(
                json!({
                    "id": "owned", "type": "subagent", "subagentId": "second-task", "origin": "app_owned",
                    "driver": "codex", "providerInstanceId": "codex", "childThreadId": "other",
                    "prompt": "Other child", "result": null,
                }),
                Some("codex"),
            ),
            work_item(
                json!({
                    "id": "persistent", "type": "dynamic_tool", "toolName": "tool", "input": {"persistent": true},
                }),
                None,
            ),
        ];
        let mut row = row(payload);
        row.latest_run.id = Some("run".into());
        row.latest_run_status = Some("completed".into());
        let family = shell(&row, 0, &providers, &items).unwrap();
        let watch12 = json!({
            "taskId": "pull-request-watch:github.com/owner/repository#12",
            "kind": "monitor", "description": "Watching pull request #12",
        });
        let watch13 = json!({
            "taskId": "pull-request-watch:github.com/owner/repository#13",
            "kind": "monitor", "description": "Watching pull request #13", "awaited": true,
        });
        assert_eq!(
            family["pendingBackgroundTasks"],
            json!([
                {"taskId": "native", "kind": "subagent", "description": "child", "providerInstanceId": "claudeCode", "childThreadId": "child"},
                watch12,
                {"taskId": "future", "kind": "background_task", "parentTaskId": "native"},
                {"taskId": "monitor", "kind": "monitor", "description": "example"},
                {"taskId": "second-task", "kind": "subagent", "description": "Other child", "nativeItemId": "owned", "providerInstanceId": "codex", "childThreadId": "other"},
                watch13,
            ])
        );
        assert_eq!(
            family["pullRequests"][0]["watch"]["passedChecks"],
            json!([])
        );
        row.latest_run_status = Some("rolled_back".into());
        assert_eq!(
            shell(&row, 0, &providers, &items).unwrap()["pendingBackgroundTasks"],
            json!([watch12, watch13])
        );
        row.active_run_id = Some("run".into());
        assert_eq!(
            shell(&row, 0, &providers, &items).unwrap()["pendingBackgroundTasks"],
            json!([])
        );
    }

    #[test]
    fn thread_wait_requires_all_running_work_to_be_waits() {
        let mut row = row(thread());
        row.active_run_id = Some("run".into());
        row.active_run_status = Some("running".into());
        let wait = work_item(
            json!({
                "type": "dynamic_tool", "toolName": "mcp__t3-code-direct__delegate_task completed",
                "input": {"mode": "wait"},
                "toolSource": {"key": "tool", "name": "Tool", "kind": "integration"},
            }),
            None,
        );
        let file = work_item(
            json!({"type": "file_change", "fileName": "example.txt"}),
            None,
        );
        assert_eq!(
            shell(&row, 0, &[], std::slice::from_ref(&wait)).unwrap()["blockedOnThreadWait"],
            true
        );
        assert_eq!(
            shell(&row, 0, &[], &[wait, file]).unwrap()["blockedOnThreadWait"],
            false
        );
    }

    #[test]
    fn nested_forks_use_their_own_membership_and_legacy_rollback_cutoff() {
        let mut states = HashMap::from([
            (
                "root",
                ShellState {
                    shell: json!({"id": "root", "historyOrigin": "v1_import"}),
                    source_id: None,
                    inherited_run_ids: None,
                    runless_item_count: 2,
                },
            ),
            (
                "fork",
                ShellState {
                    shell: json!({
                        "id": "fork", "createdAt": "1970-01-01T00:00:00.010Z",
                        "forkedFrom": {"runId": "anchor"}
                    }),
                    source_id: Some("root".into()),
                    inherited_run_ids: None,
                    runless_item_count: 0,
                },
            ),
            (
                "child",
                ShellState {
                    shell: json!({
                        "id": "child", "createdAt": "1970-01-01T00:00:00.020Z",
                        "forkedFrom": {"runId": "fork-run"}
                    }),
                    source_id: Some("fork".into()),
                    inherited_run_ids: fork_run_ids(r#"["fork-run"]"#),
                    runless_item_count: 0,
                },
            ),
        ]);
        let runs = HashMap::from([
            (
                "root".into(),
                vec![
                    ForkRun {
                        id: "rewound".into(),
                        ordinal: 1,
                        rolled_back_at: Some(9),
                        item_count: 1,
                    },
                    ForkRun {
                        id: "anchor".into(),
                        ordinal: 2,
                        rolled_back_at: Some(10),
                        item_count: 4,
                    },
                    ForkRun {
                        id: "later".into(),
                        ordinal: 3,
                        rolled_back_at: None,
                        item_count: 20,
                    },
                ],
            ),
            (
                "fork".into(),
                vec![ForkRun {
                    id: "fork-run".into(),
                    ordinal: 1,
                    rolled_back_at: Some(15),
                    item_count: 8,
                }],
            ),
        ]);
        assert_eq!(inherited_item_count("fork", &states, &runs), Some(7));
        assert_eq!(inherited_item_count("child", &states, &runs), Some(16));
        states.get_mut("child").unwrap().inherited_run_ids = fork_run_ids("[]");
        assert_eq!(inherited_item_count("child", &states, &runs), Some(8));
        states.remove("root");
        assert_eq!(inherited_item_count("child", &states, &runs), Some(1));
    }

    #[test]
    fn a_current_usage_limit_failure_replaces_the_latest_run() {
        let mut row = row(thread());
        row.latest_run.id = Some("newer".into());
        row.latest_run_status = Some("queued".into());
        row.last_error = None;
        row.blocking_run = RunColumns {
            id: Some("blocked".into()),
            requested_at: Some("2026-12-07T00:01:00Z".into()),
            stop_requested: true,
            failure_payload: Some(
                json!({
                    "id": "error-1", "threadId": "t", "runId": "blocked", "nodeId": null,
                    "providerThreadId": null, "providerTurnId": null, "nativeItemRef": null,
                    "parentItemId": null, "ordinal": 0, "status": "failed", "title": null,
                    "type": "error", "startedAt": null, "completedAt": null,
                    "updatedAt": "2026-12-07T00:02:00Z",
                    "failure": {
                        "class": "usage_limit", "message": " limited ", "code": " limit ",
                        "retryable": null, "resetAt": "2026-12-07T01:00:00Z"
                    },
                })
                .to_string(),
            ),
            ..RunColumns::default()
        };

        let blocked = shell(&row, 0, &[], &[]).unwrap();
        assert_eq!(blocked["latestRunId"], "blocked");
        assert_eq!(blocked["latestRunRequestedAt"], "2026-12-07T00:01:00.000Z");
        assert_eq!(blocked["latestRunStopRequested"], true);
        assert_eq!(blocked["status"], "failed");
        assert_eq!(blocked["lastError"], "limited");
        assert_eq!(blocked["lastErrorClass"], "usage_limit");
        assert_eq!(blocked["lastErrorCode"], "limit");
        assert_eq!(blocked["usageLimitResetAt"], "2026-12-07T01:00:00Z");

        row.last_error = Some("new session error".into());
        let superseded = shell(&row, 0, &[], &[]).unwrap();
        assert_eq!(superseded["latestRunId"], "newer");
        assert_eq!(superseded["lastError"], "new session error");
        assert_eq!(superseded["lastErrorClass"], Value::Null);

        row.last_error = None;
        row.latest_run_status = Some("failed".into());
        row.latest_run = std::mem::take(&mut row.blocking_run);
        let terminal = shell(&row, 0, &[], &[]).unwrap();
        assert_eq!(terminal["lastErrorCode"], "limit");
    }

    /// Expected values from OrchestrationV2AppThreadJson + shellFromState, run in Node.
    #[test]
    fn nested_thread_records_match_the_original() {
        let keys = [
            "opens",
            "titleRegeneration",
            "lastTitleRegeneration",
            "limitRecovery",
            "toolOverrides",
        ];
        for (patch, expected) in [
            (
                json!({}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1733.0, "score": 2.5, "picks": [{"query": "ab", "at": 5}], "extra": 1}}),
                Some(
                    json!({"opens": {"openedAt": 1733, "score": 2.5, "picks": [{"query": "ab", "at": 5}]}, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "scoredAt": 2, "score": 0, "picks": []}}),
                Some(
                    json!({"opens": {"openedAt": 1, "scoredAt": 2, "score": 0, "picks": []}, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "score": -1, "picks": []}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "score": 1, "picks": [{"query": "a", "at": 1}, {"query": "a", "at": 1}, {"query": "a", "at": 1}, {"query": "a", "at": 1}]}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "score": 1, "picks": [{"query": "😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀", "at": 1}]}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "score": 1, "picks": [{"query": "😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀", "at": 1}]}}),
                Some(
                    json!({"opens": {"openedAt": 1, "score": 1, "picks": [{"query": "😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀", "at": 1}]}, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": "garbage"}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"opens": {"openedAt": 1, "scoredAt": null, "score": 1, "picks": []}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"titleRegeneration": {"requestId": " r ", "startedAt": "2026-12-07T01:02:03Z"}}),
                Some(
                    json!({"opens": null, "titleRegeneration": {"requestId": "r", "startedAt": "2026-12-07T01:02:03.000Z"}, "lastTitleRegeneration": null, "limitRecovery": null}),
                ),
            ),
            (
                json!({"titleRegeneration": {"requestId": "", "startedAt": "2026-12-07T01:02:03Z"}}),
                None,
            ),
            (
                json!({"lastTitleRegeneration": {"status": "failed", "message": "x", "requestId": "r", "completedAt": "2026-12-07T01:02:03.5+01:00"}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": {"status": "failed", "message": "x", "requestId": "r", "completedAt": "2026-12-07T00:02:03.500Z"}, "limitRecovery": null}),
                ),
            ),
            (
                json!({"lastTitleRegeneration": {"status": "renamed", "requestId": "r", "completedAt": "2026-12-07T01:02:03Z"}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": {"status": "renamed", "requestId": "r", "completedAt": "2026-12-07T01:02:03.000Z"}, "limitRecovery": null}),
                ),
            ),
            (
                json!({"lastTitleRegeneration": {"status": "other", "requestId": "r", "completedAt": "2026-12-07T01:02:03Z"}}),
                None,
            ),
            (
                json!({"limitRecovery": {"runId": "run", "resetAt": "whenever", "autoResume": true}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": {"runId": "run", "resetAt": "whenever", "autoResume": true}}),
                ),
            ),
            (
                json!({"limitRecovery": {"requestId": "c", "runId": "run", "resetAt": "2026", "autoResume": false, "snooze": true}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": {"requestId": "c", "runId": "run", "resetAt": "2026", "autoResume": false, "snooze": true}}),
                ),
            ),
            (
                json!({"limitRecovery": {"runId": "run", "resetAt": "x", "autoResume": true, "snooze": null}}),
                None,
            ),
            (
                json!({"toolOverrides": {}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null, "toolOverrides": {}}),
                ),
            ),
            (
                json!({"toolOverrides": {"mcpServers": {" a ": true, "b": false}, "skills": {"s": true}}}),
                Some(
                    json!({"opens": null, "titleRegeneration": null, "lastTitleRegeneration": null, "limitRecovery": null, "toolOverrides": {"mcpServers": {"a": true, "b": false}, "skills": {"s": true}}}),
                ),
            ),
            (json!({"toolOverrides": {"mcpServers": {" ": true}}}), None),
            (json!({"toolOverrides": {"skills": null}}), None),
            (json!({"toolOverrides": {"skills": {"s": 1}}}), None),
        ] {
            let mut payload = thread();
            for (key, value) in patch.as_object().unwrap() {
                payload[key] = value.clone();
            }
            let got = shell(&row(payload), 0, &[], &[]).map(|shell| {
                Value::Object(
                    keys.iter()
                        .filter_map(|k| Some((k.to_string(), shell.get(*k)?.clone())))
                        .collect(),
                )
            });
            assert_eq!(got, expected, "{patch}");
        }
    }
}
