//! Thread shells, as ProjectionStore.readShellSnapshotRows + decodeShellSnapshot build them. The
//! row SQL is the original's, so the database chooses the same runs and messages.
//!
//! shortcut: Rust builds a shell only for a thread without forks, pending requests or cards,
//! background work, or pull requests; any of those returns `None` and the original
//! answers the whole call. Port those parts as cases come to cover them.

use codec_rs::schema::date_time_utc;
use rusqlite::{Connection, Row};
use serde_json::{Value, json};

use crate::orchestration_schema::{
    FailureClass, shell_run_status, shell_thread, turn_item_failure,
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

fn presented_shell_run_id(thread_id: &str) -> String {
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
WHERE t.deleted_at IS NULL{where_sql}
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
    latest_run_status: Option<String>,
    latest_run: RunColumns,
    blocking_run: RunColumns,
    active_run_id: Option<String>,
    active_run_status: Option<String>,
    activity_run_status: Option<String>,
    activity_run_started_at: Option<String>,
    last_error: Option<String>,
    /// A pending request or card: the original builds that shell.
    needs_original: bool,
    latest_user_message_at: Option<String>,
    latest_user_authored_message_at: Option<String>,
    has_actionable_proposed_plan: bool,
}

/// A column the original reads as text or null; any other SQLite type fails its row decode.
fn text(row: &Row<'_>, name: &str) -> rusqlite::Result<Option<String>> {
    row.get(name)
}

fn shell_row(row: &Row<'_>) -> rusqlite::Result<ShellRow> {
    let mut needs_original = false;
    for name in [
        "pending_request_payload_json",
        "pending_secret_request_payload_json",
        "pending_link_request_payload_json",
    ] {
        needs_original |= text(row, name)?.is_some();
    }
    Ok(ShellRow {
        thread_id: row.get("thread_id")?,
        payload_json: row.get("payload_json")?,
        forked_from_run_source: text(row, "forked_from_run_source_thread_id")?,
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
        needs_original,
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
  ), 0) AS item_count
FROM orchestration_v2_projection_thread_item_counts totals
WHERE totals.thread_id IN (SELECT value FROM json_each(?1))";

const PROVIDER_THREADS_SQL: &str = r"SELECT thread_id, payload_json
FROM orchestration_v2_projection_provider_threads
WHERE thread_id IN (SELECT value FROM json_each(?1))";

/// ProjectionStore selectShellPendingTurnItemRows, thread ids only: Rust only asks whether any exist.
const PENDING_TURN_ITEMS_SQL: &str = r"SELECT i.thread_id
FROM orchestration_v2_projection_turn_items i
  INDEXED BY orchestration_v2_projection_turn_items_shell_pending_idx
LEFT JOIN orchestration_v2_projection_runs r
  ON r.run_id = i.run_id
WHERE i.type IN ('command_execution', 'dynamic_tool', 'subagent')
  AND i.status NOT IN ('completed', 'interrupted', 'failed', 'cancelled')
  AND (i.run_id IS NULL OR r.status <> 'rolled_back')
  AND i.thread_id IN (SELECT value FROM json_each(?1))
UNION ALL
SELECT i.thread_id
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
SELECT i.thread_id
FROM orchestration_v2_projection_turn_items i
WHERE i.run_id IN (SELECT value FROM json_each(?2))
  AND i.type IN ('file_change', 'file_search', 'web_search', 'compaction')
  AND i.status IN ('running', 'waiting')";

/// OrchestrationEventStore.latestApplicationSequence: what loadShellSnapshotParts answers with.
const SEQUENCE_SQL: &str = r"SELECT MAX(sequence) FROM orchestration_events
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
    goal: Value,
}

fn provider_thread(payload: &str) -> Option<ProviderThread> {
    let value: Value = serde_json::from_str(payload).ok()?;
    let thread = value.as_object()?;
    // Background tasks feed pendingBackgroundTasks, which Rust does not build yet.
    if thread
        .get("pendingBackgroundTasks")
        .and_then(Value::as_array)
        .is_some_and(|tasks| !tasks.is_empty())
    {
        return None;
    }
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
        provider_instance_id: thread.get("providerInstanceId")?.as_str()?.to_string(),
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
    has_pending_items: bool,
) -> Option<Value> {
    if row.needs_original || row.forked_from_run_source.is_some() || has_pending_items {
        return None;
    }
    let mut shell = shell_thread(&row.payload_json)?;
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
    // deriveBlockedOnThreadWait needs a pending wait item; threads with any go to the original.
    put("blockedOnThreadWait", json!(false));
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
    put("pendingRuntimeRequest", Value::Null);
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
    // derivePendingBackgroundWork with no provider tasks, pending items or pull request watches.
    put("pendingBackgroundTasks", json!([]));
    put("providerInstanceHistory", provider_history);
    put("goal", goal);
    put("itemCount", json!(item_count));
    // visibleItemCountForShell: a thread that is not a fork shows its own items.
    put("visibleItemCount", json!(item_count));
    Some(Value::Object(shell))
}

/// Shells of the threads `where_sql` selects, with `params` bound from ?1, and the snapshot
/// sequence, read in one transaction as loadShellSnapshotParts does.
fn snapshot(
    db: &Connection,
    where_sql: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Option<(i64, Vec<Value>)> {
    let tx = db.unchecked_transaction().ok()?;
    let rows = tx
        .prepare(&shell_thread_rows_sql(where_sql))
        .ok()?
        .query_map(params, shell_row)
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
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
    let counts: std::collections::HashMap<String, i64> = tx
        .prepare(ITEM_COUNTS_SQL)
        .ok()?
        .query_map([&ids], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .collect::<Result<_, _>>()
        .ok()?;
    let mut provider_threads: std::collections::HashMap<String, Vec<ProviderThread>> =
        std::collections::HashMap::new();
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
    let pending: std::collections::HashSet<String> = tx
        .prepare(PENDING_TURN_ITEMS_SQL)
        .ok()?
        .query_map([&ids, &running], |r| r.get(0))
        .ok()?
        .collect::<Result<_, _>>()
        .ok()?;
    let sequence: Option<i64> = tx.query_row(SEQUENCE_SQL, [], |r| r.get(0)).ok()?;
    tx.commit().ok()?;
    let shells = rows
        .iter()
        .map(|row| {
            shell(
                row,
                counts.get(&row.thread_id).copied().unwrap_or(0),
                provider_threads
                    .get(&row.thread_id)
                    .map_or(&[][..], Vec::as_slice),
                pending.contains(&row.thread_id),
            )
        })
        .collect::<Option<Vec<_>>>()?;
    Some((sequence.unwrap_or(0), shells))
}

/// ws.ts getThreadFamily: readOmittableShellRows({ location: "active", familyOf }).
pub fn thread_family(db: &Connection, thread_id: &str) -> Option<Value> {
    let (sequence, shells) = snapshot(
        db,
        " AND t.archived_at IS NULL AND CASE WHEN json_valid(t.payload_json)
            THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END = (
            SELECT json_extract(member.payload_json, '$.lineage.rootThreadId')
            FROM orchestration_v2_projection_threads member
            WHERE member.thread_id = ?1)",
        &[&thread_id],
    )?;
    let (active, archived): (Vec<Value>, Vec<Value>) = shells
        .into_iter()
        .partition(|shell| shell["archivedAt"].is_null());
    Some(json!({
        "snapshotSequence": sequence,
        "threads": active.into_iter().chain(archived).collect::<Vec<_>>(),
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
            latest_run_status: None,
            latest_run: RunColumns::default(),
            blocking_run: RunColumns::default(),
            active_run_id: None,
            active_run_status: None,
            activity_run_status: Some("queued".into()),
            activity_run_started_at: None,
            last_error: Some("boom".into()),
            needs_original: false,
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
        let shell = shell(&row(thread()), 4, &[], false).unwrap();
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
            super::shell(&row(old), 0, &[], false)
                .unwrap()
                .get("tags")
                .is_none()
        );
        let mut missing_date = thread();
        missing_date.as_object_mut().unwrap().remove("archivedAt");
        assert!(super::shell(&row(missing_date), 0, &[], false).is_none());

        let mut needs = row(thread());
        needs.needs_original = true;
        assert!(super::shell(&needs, 0, &[], false).is_none());
        assert!(super::shell(&row(thread()), 0, &[], true).is_none());
        for (key, value) in [
            ("forkedFrom", json!({ "type": "node", "nodeId": "n" })),
            ("pullRequests", json!([{}])),
            ("linkedPullRequest", json!({})),
            ("createdAt", json!("not a date")),
        ] {
            let mut payload = thread();
            payload[key] = value;
            assert!(
                super::shell(&row(payload), 0, &[], false).is_none(),
                "{key}"
            );
        }
        assert_eq!(shell_run_status(Some("weird")), "failed");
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

        let blocked = shell(&row, 0, &[], false).unwrap();
        assert_eq!(blocked["latestRunId"], "blocked");
        assert_eq!(blocked["latestRunRequestedAt"], "2026-12-07T00:01:00.000Z");
        assert_eq!(blocked["latestRunStopRequested"], true);
        assert_eq!(blocked["status"], "failed");
        assert_eq!(blocked["lastError"], "limited");
        assert_eq!(blocked["lastErrorClass"], "usage_limit");
        assert_eq!(blocked["lastErrorCode"], "limit");
        assert_eq!(blocked["usageLimitResetAt"], "2026-12-07T01:00:00Z");

        row.last_error = Some("new session error".into());
        let superseded = shell(&row, 0, &[], false).unwrap();
        assert_eq!(superseded["latestRunId"], "newer");
        assert_eq!(superseded["lastError"], "new session error");
        assert_eq!(superseded["lastErrorClass"], Value::Null);

        row.last_error = None;
        row.latest_run_status = Some("failed".into());
        row.latest_run = std::mem::take(&mut row.blocking_run);
        let terminal = shell(&row, 0, &[], false).unwrap();
        assert_eq!(terminal["lastErrorCode"], "limit");
    }
}
