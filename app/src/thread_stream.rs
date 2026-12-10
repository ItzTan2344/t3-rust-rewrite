//! `orchestration.subscribeThread` (ws.ts subscribeOrchestrationV2Thread) for a resume: a
//! subscriber with `afterSequence` gets the thread's events after its cursor, the completion
//! marker, then a live tail, when the original would replay. A subscribe that needs a snapshot (no
//! cursor, or one the original would not replay) goes to the original, decided before answering.
//! The original learns of new events from an in-memory PubSub; Rust polls `orchestration_events`
//! (ADR-026). The original's thread viewer count does not see Rust's subscribers (ADR-027).

use axum::extract::ws::Message;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::sync::mpsc;

use crate::schema::schemas;
use crate::wire_projection::{json_bytes, project_checkpoint, project_context_handoff, project_turn_item};

/// ThreadLiveEventCoalescer COALESCE_WINDOW: polling at the same pace adds at most one window.
const POLL: Duration = Duration::from_millis(50);
const BATCH: i64 = 512;
// ThreadStream.ts THREAD_RESUME_MAX_REPLAY_EVENTS, ..._ENCODED_BYTES and ..._RAW_PAYLOAD_BYTES.
const MAX_REPLAY_EVENTS: i64 = 128;
const MAX_REPLAY_ENCODED_BYTES: usize = 1_048_576;
const MAX_RAW_PAYLOAD_BYTES: i64 = 1_048_576;
// WireProjection.ts LIVE_DEDUPE_MEMORY.
const DEDUPE_MEMORY: usize = 32;

/// contracts knownDomainEventTypes: the OrchestrationV2DomainEvent members' types.
const KNOWN_EVENT_TYPES: &[&str] = &[
    "thread.created", "thread.archived", "thread.unarchived", "thread.deleted", "thread.settled",
    "thread.unsettled", "thread.snoozed", "thread.unsnoozed", "thread.pinned",
    "thread.auto-settle-set", "thread.unpinned", "thread.pin-reordered", "thread.active-reordered",
    "thread.tags-updated", "thread.tool-overrides-updated", "thread.visited", "thread.marked-unread",
    "thread.metadata-updated", "thread.pull-request-synced", "thread.issue-synced",
    "thread.runtime-mode-updated", "thread.interaction-mode-updated",
    "thread.model-selection-updated", "thread.provider-switched", "thread.guest-share-updated",
    "thread.pull-request-link-updated", "thread.visit-recorded", "run.created", "run.updated",
    "run.background-work-cancelled", "run.output-submitted", "run-attempt.created",
    "run-attempt.updated", "node.updated", "subagent.updated", "provider-session.attached",
    "provider-session.updated", "provider-session.detached", "provider-thread.updated",
    "provider-turn.updated", "runtime-request.updated", "message.updated", "turn-item.updated",
    "plan.updated", "checkpoint-scope.created", "checkpoint.captured",
    "checkpoint.rollback-requested", "context-handoff.updated", "context-transfer.created",
    "context-transfer.updated",
];

/// OrchestrationEventStore restoredPayloadJson: a repeated subagent prompt points at its anchor row.
const RESTORED_PAYLOAD: &str = "CASE
    WHEN e.event_type IN ('subagent.updated', 'turn-item.updated')
      AND json_type(e.payload_json, '$.promptSequence') = 'integer'
    THEN json_set(
      json_remove(e.payload_json, '$.promptSequence'),
      '$.prompt',
      (SELECT json_extract(anchor.payload_json, '$.prompt')
       FROM orchestration_events AS anchor
       WHERE anchor.sequence = json_extract(e.payload_json, '$.promptSequence')))
    ELSE e.payload_json
  END";

struct Request {
    thread_id: String,
    after: i64,
    marker: bool,
    dedupe: bool,
}

/// OrchestrationV2SubscribeThreadInput with a cursor, for payloads it decodes unchanged. Anything
/// else (no cursor, bad types, unknown keys) goes to the original.
fn request(payload: &Value) -> Option<Request> {
    let mut thread_id = None;
    let mut after = None;
    let (mut marker, mut dedupe) = (false, false);
    for (key, value) in payload.as_object()? {
        match key.as_str() {
            "threadId" => thread_id = Some(crate::projection::trimmed(value)?.to_owned()),
            // NonNegativeInt: a safe integer.
            "afterSequence" => after = Some(value.as_u64().filter(|n| *n < 1 << 53)? as i64),
            "requestCompletionMarker" => marker = value.as_bool()?,
            "acceptDedupedBodies" => dedupe = value.as_bool()?,
            // Only shape a snapshot, which Rust never sends.
            "acceptBoundedSnapshot" | "acceptDeferredWork" | "acceptCompactTurnItems"
            | "acceptCompactIds" => {
                value.as_bool()?;
            }
            _ => return None,
        }
    }
    Some(Request { thread_id: thread_id?, after: after?, marker, dedupe })
}

/// One replayed or live item, decoded: `{ kind: "event", sequence, event }` before encoding.
struct Item {
    sequence: i64,
    event: Value,
}

/// The frames to send now after starting the task that sends the rest, one chunk per client
/// `Ack`. `None`: the original's.
pub(crate) fn subscribe(
    home: &Path,
    request_id: &str,
    payload: &Value,
    acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) -> Option<Vec<Value>> {
    let request = request(payload)?;
    let (high, replay) =
        crate::projection::read(home, |db| resume_reads(db, &request.thread_id, request.after))?;
    let mut dedupe = request.dedupe.then(Deduper::default);
    let first = if replay.is_empty() {
        None
    } else {
        Some(chunk(request_id, encode_items(replay, &mut dedupe)?))
    };
    tokio::spawn(live(
        home.to_path_buf(),
        request_id.to_string(),
        request.thread_id,
        Tail { marker: request.marker, cursor: high, dedupe, acked: first.is_none() },
        acks,
        to_client,
    ));
    Some(first.into_iter().collect())
}

/// ws.ts subscribeOrchestrationV2Thread's resume decision and replay, in one transaction: `None`
/// when the original would send a snapshot or Rust cannot read a row, else the thread's
/// high-water and the replay items.
fn resume_reads(db: &Connection, thread_id: &str, after: i64) -> Option<(i64, Vec<Item>)> {
    let tx = db.unchecked_transaction().ok()?;
    // ThreadManagement.ensureLegacyTranscript imports a migrated V1 transcript first: a write.
    let pending_import = tx
        .query_row(
            "SELECT 1 FROM orchestration_v2_legacy_imports
             WHERE thread_id = ?1 AND transcript_imported_at IS NULL",
            [thread_id],
            |_| Ok(()),
        )
        .optional_row()?;
    if pending_import {
        return None;
    }
    let high: i64 = tx
        .query_row(
            "SELECT MAX(sequence) FROM orchestration_events
               INDEXED BY idx_orchestration_events_agent_stream_sequence
             WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1",
            [thread_id],
            |r| r.get::<_, Option<i64>>(0),
        )
        .ok()?
        .unwrap_or(0);
    let pruned: i64 = tx
        .query_row(
            "SELECT last_sequence FROM orchestration_v2_projection_metadata
             WHERE projection_name = 'event-log-pruned-through'",
            [],
            |r| r.get(0),
        )
        .or_else(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => Ok(0),
            e => Err(e),
        })
        .ok()?;
    if after > high || (after < high && after < pruned) {
        return None;
    }
    // OrchestrationEventStore.getAgentReplayStats.
    let (count, raw_bytes, has_create): (i64, i64, bool) = tx
        .query_row(
            &format!(
                "SELECT COUNT(*), COALESCE(SUM(octet_length(payload_json)), 0),
                    COALESCE(MAX(event_type = 'thread.created'), 0)
                 FROM (
                   SELECT {RESTORED_PAYLOAD} AS payload_json, e.event_type
                   FROM orchestration_events AS e
                   WHERE e.aggregate_kind = 'thread' AND e.stream_id = ?1
                     AND e.application_event_version = 2
                     AND e.sequence > ?2 AND e.sequence <= ?3
                   ORDER BY e.sequence ASC
                   LIMIT ?4)"
            ),
            rusqlite::params![thread_id, after, high, MAX_REPLAY_EVENTS + 1],
            |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0)),
        )
        .ok()?;
    if count > MAX_REPLAY_EVENTS || raw_bytes > MAX_RAW_PAYLOAD_BYTES {
        return None;
    }
    // A recreated thread replays as a snapshot when its shell exists (ProjectionStore.getThreadShell).
    if has_create {
        let live = tx
            .query_row(
                "SELECT 1 FROM orchestration_v2_projection_threads
                 WHERE thread_id = ?1 AND deleted_at IS NULL",
                [thread_id],
                |_| Ok(()),
            )
            .optional_row()?;
        if live {
            return None;
        }
    }
    let (_, rows) = read_items(&tx, thread_id, after, high, MAX_REPLAY_EVENTS + 1, true)?;
    let rows = rows.ok()?;
    // A deleted thread reads as gone: its replay starts at the deletion.
    let start = rows
        .iter()
        .rposition(|i| i.event["type"] == "thread.deleted")
        .unwrap_or(0);
    let replay = coalesce(rows.into_iter().skip(start).collect());
    // ThreadStream.decideThreadResume.
    // shortcut: sizes the encoded items, where the original sizes JSON.stringify of its decoded
    // ones; they differ only by how dates print, near the 1 MiB edge.
    let mut bytes = 0;
    for item in &replay {
        bytes += json_bytes(&encode_item(item)?);
        if bytes > MAX_REPLAY_ENCODED_BYTES {
            return None;
        }
    }
    Some((high, replay))
}

trait OptionalRow {
    fn optional_row(self) -> Option<bool>;
}

impl OptionalRow for rusqlite::Result<()> {
    /// Whether the row exists; `None` for a failed read.
    fn optional_row(self) -> Option<bool> {
        match self {
            Ok(()) => Some(true),
            Err(rusqlite::Error::QueryReturnedNoRows) => Some(false),
            Err(_) => None,
        }
    }
}

/// OrchestrationEventStore.readAgentEvents for one thread: the last sequence read and its events,
/// decoded and projected for the wire (WireProjection.projectDomainEventForWire). `skip_unknown`
/// drops rows of unknown event types as client replay does; otherwise one fails the read, as the
/// original's live tail does. `Err`: a row Rust cannot answer for. `None`: a failed query.
#[allow(clippy::type_complexity)]
fn read_items(
    db: &Connection,
    thread_id: &str,
    after: i64,
    through: i64,
    limit: i64,
    skip_unknown: bool,
) -> Option<(i64, Result<Vec<Item>, ()>)> {
    let mut statement = db
        .prepare(&format!(
            "SELECT e.sequence, e.event_id, e.event_type, e.occurred_at, {RESTORED_PAYLOAD},
                e.metadata_json
             FROM orchestration_events AS e
             WHERE e.sequence > ?1 AND e.sequence <= ?2
               AND e.application_event_version = 2 AND e.aggregate_kind = 'thread'
               AND e.stream_id = ?3
             ORDER BY e.sequence ASC
             LIMIT ?4"
        ))
        .ok()?;
    let mut rows = statement
        .query(rusqlite::params![after, through, thread_id, limit])
        .ok()?;
    let mut last = after;
    let mut items = Vec::new();
    while let Some(row) = rows.next().ok()? {
        let sequence: i64 = row.get(0).ok()?;
        last = sequence;
        let event_type: String = row.get(2).ok()?;
        if !KNOWN_EVENT_TYPES.contains(&event_type.as_str()) {
            if skip_unknown {
                continue;
            }
            return Some((last, Err(())));
        }
        let (Some(payload), Some(metadata)) = (
            row.get::<_, String>(4).ok().and_then(|t| serde_json::from_str::<Value>(&t).ok()),
            row.get::<_, String>(5).ok().and_then(|t| serde_json::from_str::<Value>(&t).ok()),
        ) else {
            return Some((last, Err(())));
        };
        let mut event = json!({
            "id": row.get::<_, String>(1).ok()?,
            "threadId": thread_id,
            "type": event_type,
            "occurredAt": row.get::<_, String>(3).ok()?,
            "payload": payload,
        });
        for key in ["runId", "nodeId", "driver", "providerInstanceId", "rawEventId"] {
            if let Some(value) = metadata.get(key) {
                event[key] = value.clone();
            }
        }
        let Some(event) = schemas().decode("domainEvent", &event).ok().and_then(for_wire) else {
            return Some((last, Err(())));
        };
        items.push(Item { sequence, event });
    }
    Some((last, Ok(items)))
}

/// WireProjection.projectDomainEventForWire on a decoded event.
fn for_wire(mut event: Value) -> Option<Value> {
    let payload = event.get("payload")?.clone();
    event["payload"] = match event["type"].as_str()? {
        "turn-item.updated" => project_turn_item(&payload)?,
        "context-handoff.updated" => project_context_handoff(payload),
        "checkpoint.captured" => project_checkpoint(payload),
        _ => return Some(event),
    };
    Some(event)
}

/// ThreadLiveEventCoalescer coalescibleUpdateKey.
fn coalescible_key(event: &Value) -> Option<String> {
    let payload = &event["payload"];
    let kind = event["type"].as_str()?;
    let prefix = format!(
        "{}\0{}\0{kind}",
        event["threadId"].as_str()?,
        event["runId"].as_str().unwrap_or("")
    );
    if kind == "message.updated" {
        return (payload["role"] == "assistant" && payload["streaming"] == true)
            .then(|| format!("{prefix}\0{}", payload["id"].as_str().unwrap_or("")));
    }
    if kind != "turn-item.updated" || payload["status"] != "running" {
        return None;
    }
    let item_type = payload["type"].as_str()?;
    match item_type {
        "assistant_message" | "reasoning" if payload["streaming"] != true => return None,
        "assistant_message" | "reasoning" | "command_execution" | "file_change" | "file_search"
        | "web_search" | "dynamic_tool" => {}
        _ => return None,
    }
    Some(format!("{prefix}\0{item_type}\0{}", payload["id"].as_str().unwrap_or("")))
}

/// ThreadLiveEventCoalescer.coalesceLiveUpdatedEvents: within a run of coalescible updates, the
/// latest per key, each at its own position.
fn coalesce(items: Vec<Item>) -> Vec<Item> {
    let mut latest: Vec<(String, usize)> = Vec::new();
    let mut pending_keys: Vec<(String, String)> = Vec::new();
    let mut superseded = vec![false; items.len()];
    for (index, item) in items.iter().enumerate() {
        let Some(key) = coalescible_key(&item.event) else {
            latest.clear();
            pending_keys.clear();
            continue;
        };
        let kind = item.event["type"].as_str().unwrap_or("").to_owned();
        match pending_keys.iter_mut().find(|(k, _)| *k == kind) {
            Some((_, pending)) => {
                if *pending != key {
                    latest.clear();
                }
                *pending = key.clone();
            }
            None => pending_keys.push((kind, key.clone())),
        }
        match latest.iter_mut().find(|(k, _)| *k == key) {
            Some((_, previous)) => {
                superseded[*previous] = true;
                *previous = index;
            }
            None => latest.push((key, index)),
        }
    }
    items
        .into_iter()
        .zip(superseded)
        .filter(|(_, gone)| !gone)
        .map(|(item, _)| item)
        .collect()
}

/// A bounded most-recently-set map (WireProjection.ts `remember`).
#[derive(Default)]
struct Memory(Vec<(String, Value)>);

impl Memory {
    fn remember(&mut self, key: &str, value: Value) {
        self.0.retain(|(k, _)| k != key);
        self.0.push((key.to_owned(), value));
        if self.0.len() > DEDUPE_MEMORY {
            self.0.remove(0);
        }
    }

    fn get(&self, key: &Value) -> Option<&Value> {
        let key = key.as_str()?;
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }
}

/// WireProjection.makeLiveBodyDeduper over decoded events: a body the client received in its
/// record event ships blank and marked when a turn item (or a repeated subagent record) repeats it.
#[derive(Default)]
struct Deduper {
    messages: Memory,
    checkpoints: Memory,
    subagents: Memory,
}

impl Deduper {
    fn apply(&mut self, event: &mut Value) {
        let kind = event["type"].as_str().unwrap_or("").to_owned();
        let payload = &mut event["payload"];
        match kind.as_str() {
            "message.updated" => {
                if let Some(id) = payload["id"].as_str() {
                    self.messages.remember(id, payload["text"].clone());
                }
            }
            "checkpoint.captured" => {
                if let Some(id) = payload["id"].as_str() {
                    self.checkpoints.remember(id, payload["files"].clone());
                }
            }
            "subagent.updated" => {
                let record = json!({ "prompt": payload["prompt"], "result": payload["result"] });
                let id = payload["id"].clone();
                dedupe_subagent(payload, self.subagents.get(&id));
                if let Some(id) = id.as_str() {
                    self.subagents.remember(id, record);
                }
            }
            "turn-item.updated" => self.dedupe_turn_item(payload),
            _ => {}
        }
    }

    /// orchestrationV2DedupedBodies.dedupeTurnItemBodies.
    fn dedupe_turn_item(&self, item: &mut Value) {
        let Some(map) = item.as_object_mut() else { return };
        match map.get("type").and_then(Value::as_str) {
            Some("user_message" | "assistant_message") => {
                let text = map.get("text").cloned().unwrap_or(Value::Null);
                let known = map.get("messageId").and_then(|id| self.messages.get(id));
                if text != "" && known == Some(&text) {
                    map.insert("text".into(), json!(""));
                    map.insert("textOmitted".into(), json!(true));
                }
            }
            Some("checkpoint") => {
                let files = map.get("files").cloned().unwrap_or(Value::Null);
                let known = map.get("checkpointId").and_then(|id| self.checkpoints.get(id));
                if files.as_array().is_some_and(|f| !f.is_empty()) && known == Some(&files) {
                    map.insert("files".into(), json!([]));
                    map.insert("filesOmitted".into(), json!(true));
                }
            }
            Some("subagent") => {
                let previous = map.get("subagentId").and_then(|id| self.subagents.get(id)).cloned();
                dedupe_subagent(item, previous.as_ref());
            }
            _ => {}
        }
    }
}

/// orchestrationV2DedupedBodies.dedupeSubagentBodies.
fn dedupe_subagent(value: &mut Value, previous: Option<&Value>) {
    let Some(previous) = previous else { return };
    if value["prompt"] != "" && previous["prompt"] == value["prompt"] {
        value["prompt"] = json!("");
        value["promptOmitted"] = json!(true);
    }
    if !value["result"].is_null() && previous["result"] == value["result"] {
        value["result"] = Value::Null;
        value["resultOmitted"] = json!(true);
    }
}

/// The deduped-body markers: only the wire schema has them, after these fields (`None`: last).
const MARKERS: &[(&str, Option<&str>)] = &[
    ("textOmitted", Some("text")),
    ("filesOmitted", None),
    ("promptOmitted", None),
    ("resultOmitted", None),
];

/// The wire item: OrchestrationV2ThreadStreamItem's event member, encoded. The stored-event
/// schema encodes it; the markers it lacks go back where the wire schema puts them.
fn encode_item(item: &Item) -> Option<Value> {
    let mut event = item.event.clone();
    let payload = event.get_mut("payload")?.as_object_mut()?;
    let markers: Vec<_> = MARKERS
        .iter()
        .filter(|(key, _)| payload.remove(*key).is_some())
        .collect();
    let mut encoded = schemas().encode("domainEvent", &event).ok()?;
    if !markers.is_empty() {
        let payload = encoded.get_mut("payload")?.as_object_mut()?;
        let mut out = serde_json::Map::new();
        for (key, value) in std::mem::take(payload) {
            let after = markers.iter().find(|(_, a)| *a == Some(key.as_str()));
            out.insert(key, value);
            if let Some((marker, _)) = after {
                out.insert((*marker).into(), json!(true));
            }
        }
        for (marker, after) in &markers {
            if after.is_none() {
                out.insert((*marker).into(), json!(true));
            }
        }
        *payload = out;
    }
    Some(json!({ "kind": "event", "sequence": item.sequence, "event": encoded }))
}

fn encode_items(items: Vec<Item>, dedupe: &mut Option<Deduper>) -> Option<Vec<Value>> {
    items
        .into_iter()
        .map(|mut item| {
            if let Some(d) = dedupe.as_mut() {
                d.apply(&mut item.event);
            }
            encode_item(&item)
        })
        .collect()
}

fn chunk(request_id: &str, values: Vec<Value>) -> Value {
    json!({ "_tag": "Chunk", "requestId": request_id, "values": values })
}

struct Tail {
    marker: bool,
    cursor: i64,
    dedupe: Option<Deduper>,
    acked: bool,
}

/// The marker, then each polled batch coalesced, one chunk per client `Ack`.
async fn live(
    home: PathBuf,
    request_id: String,
    thread_id: String,
    tail: Tail,
    mut acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) {
    let Tail { marker: mut marker_pending, mut cursor, mut dedupe, mut acked } = tail;
    let mut pending: Vec<Value> = Vec::new();
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            ack = acks.recv() => {
                // The sender goes when the client interrupts or the socket closes.
                if ack.is_none() { return; }
                acked = true;
            }
            _ = tick.tick() => {
                let (home, thread) = (home.clone(), thread_id.clone());
                let Ok(read) = tokio::task::spawn_blocking(move || {
                    crate::projection::read(&home, |db| read_items(db, &thread, cursor, i64::MAX, BATCH, false))
                })
                .await
                else {
                    return;
                };
                // A failed query is retried at the next poll.
                if let Some((last, items)) = read {
                    let encoded = items.ok().and_then(|items| encode_items(coalesce(items), &mut dedupe));
                    let Some(encoded) = encoded else {
                        // A row Rust cannot send: end as the original's stream error does, so the
                        // client resubscribes from its cursor (which Rust then leaves to the original).
                        // shortcut: the error carries no cause, which the original's does.
                        let exit = json!({ "_tag": "Exit", "requestId": request_id, "exit": { "_tag": "Failure", "cause": [{ "_tag": "Fail", "error": {
                            "_tag": "OrchestrationV2GetThreadProjectionError",
                            "threadId": thread_id,
                            "message": format!("Failed while streaming orchestration V2 thread {thread_id}"),
                        } }] } });
                        let _ = to_client.send(Message::Text(exit.to_string().into()));
                        return;
                    };
                    cursor = last;
                    pending.extend(encoded);
                }
            }
        }
        if !acked {
            continue;
        }
        let values = if marker_pending {
            marker_pending = false;
            vec![json!({ "kind": "synchronized" })]
        } else if !pending.is_empty() {
            std::mem::take(&mut pending)
        } else {
            continue;
        };
        acked = false;
        if to_client
            .send(Message::Text(chunk(&request_id, values).to_string().into()))
            .is_err()
        {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(sequence: i64, kind: &str, payload: Value) -> Item {
        Item {
            sequence,
            event: json!({ "threadId": "t", "runId": "r", "type": kind, "payload": payload }),
        }
    }

    fn streaming(id: &str) -> Value {
        json!({ "id": id, "type": "assistant_message", "status": "running", "streaming": true })
    }

    #[test]
    fn request_needs_a_cursor_and_known_keys() {
        let r = request(&json!({ "threadId": "t", "afterSequence": 4, "acceptDedupedBodies": true, "acceptCompactIds": true })).unwrap();
        assert_eq!((r.after, r.dedupe, r.marker), (4, true, false));
        assert!(request(&json!({ "threadId": "t" })).is_none());
        assert!(request(&json!({ "threadId": "t", "afterSequence": -1 })).is_none());
        assert!(request(&json!({ "threadId": " t", "afterSequence": 1 })).is_none());
        assert!(request(&json!({ "threadId": "t", "afterSequence": 1, "extra": 1 })).is_none());
        assert!(request(&json!({ "threadId": "t", "afterSequence": 1, "acceptCompactIds": 1 })).is_none());
    }

    #[test]
    fn coalesces_streaming_updates_until_another_event() {
        let items = vec![
            event(1, "turn-item.updated", streaming("a")),
            event(2, "turn-item.updated", streaming("a")),
            event(3, "turn-item.updated", streaming("a")),
            event(4, "run.updated", json!({})),
            event(5, "turn-item.updated", streaming("a")),
            event(6, "turn-item.updated", streaming("b")),
            event(7, "turn-item.updated", streaming("a")),
        ];
        let kept: Vec<i64> = coalesce(items).iter().map(|i| i.sequence).collect();
        // Switching item identity within a family clears what may coalesce (6 then 7 keep 5).
        assert_eq!(kept, [3, 4, 5, 6, 7]);
    }

    #[test]
    fn dedupes_bodies_the_client_already_received() {
        let mut d = Deduper::default();
        let mut message = json!({ "type": "message.updated", "payload": { "id": "m", "text": "hi" } });
        d.apply(&mut message);
        let mut item = json!({ "type": "turn-item.updated", "payload": { "type": "user_message", "messageId": "m", "text": "hi" } });
        d.apply(&mut item);
        assert_eq!(item["payload"], json!({ "type": "user_message", "messageId": "m", "text": "", "textOmitted": true }));
        let mut other = json!({ "type": "turn-item.updated", "payload": { "type": "user_message", "messageId": "m", "text": "changed" } });
        d.apply(&mut other);
        assert_eq!(other["payload"]["text"], "changed");
        let mut first = json!({ "type": "subagent.updated", "payload": { "id": "s", "prompt": "p", "result": null } });
        d.apply(&mut first);
        assert_eq!(first["payload"]["prompt"], "p");
        let mut again = json!({ "type": "subagent.updated", "payload": { "id": "s", "prompt": "p", "result": "r" } });
        d.apply(&mut again);
        assert_eq!(again["payload"], json!({ "id": "s", "prompt": "", "result": "r", "promptOmitted": true }));
    }
}
