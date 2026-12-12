//! `OrchestrationEventStore.appendAgentEvents` in Rust (ADR-043): the thread-event half of the
//! event log. Nothing serves from it yet (ADR-040); `scripts/check-event-store.mjs` appends the
//! same events with the original and compares every row.

use std::collections::VecDeque;

use rusqlite::Connection;
use serde_json::{Map, Value, json};

use crate::schema::{Fail, schemas};

/// The original remembers the last full-prompt row of this many subagents.
const PROMPT_HINTS: usize = 4096;

#[derive(Debug)]
pub enum AppendError {
    Sqlite(rusqlite::Error),
    /// The event does not encode for the log (the original fails the append too).
    Encode(Fail),
}

impl From<rusqlite::Error> for AppendError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

#[derive(Default)]
pub struct EventStore {
    /// `type:subagentId` to the sequence of its last row that holds the full prompt, oldest first.
    hints: VecDeque<(String, i64)>,
}

impl EventStore {
    /// The prompt-anchor hints, to put back when a larger transaction around an append rolls back.
    pub fn snapshot_hints(&self) -> VecDeque<(String, i64)> {
        self.hints.clone()
    }

    pub fn restore_hints(&mut self, hints: VecDeque<(String, i64)>) {
        self.hints = hints;
    }

    /// Appends `events` (typed domain events, as `schemas().decode("domainEvent", ..)` returns
    /// them) in order inside one transaction; returns their sequences.
    pub fn append_agent_events(
        &mut self,
        db: &Connection,
        command_id: Option<&str>,
        events: &[Value],
    ) -> Result<Vec<i64>, AppendError> {
        let hints_before = self.hints.clone();
        let result = (|| {
            let tx = crate::persistence::Scope::new(db)?;
            let mut sequences = Vec::with_capacity(events.len());
            for event in events {
                sequences.push(self.append_one(&tx, command_id, event)?);
            }
            tx.commit()?;
            Ok(sequences)
        })();
        if result.is_err() {
            self.hints = hints_before;
        }
        result
    }

    fn append_one(
        &mut self,
        db: &Connection,
        command_id: Option<&str>,
        event: &Value,
    ) -> Result<i64, AppendError> {
        let encoded = schemas()
            .encode("domainEvent", event)
            .map_err(AppendError::Encode)?;
        let field = |name: &str| encoded.get(name);
        let text = |name: &str| field(name).and_then(Value::as_str);
        let payload = field("payload").cloned().unwrap_or(Value::Null);
        let subagent = match text("type") {
            Some("subagent.updated") => Some(&payload),
            Some("turn-item.updated") if payload.get("type").and_then(Value::as_str) == Some("subagent") => {
                Some(&payload)
            }
            _ => None,
        }
        .filter(|p| p.get("id").is_some());
        let prompt_key = subagent.map(|p| {
            format!(
                "{}:{}",
                text("type").unwrap_or_default(),
                p.get("id").map(plain_string).unwrap_or_default()
            )
        });
        let hint = prompt_key
            .as_ref()
            .and_then(|key| self.hints.iter().find(|(k, _)| k == key).map(|(_, seq)| *seq));
        let payload_json = payload.to_string();
        // Repeated progress prompts point at an anchor row instead of repeating the text.
        let stored_payload = match (hint, subagent) {
            (Some(_), Some(_)) => {
                "CASE WHEN EXISTS (SELECT 1 FROM orchestration_events WHERE sequence = :hint \
                 AND json_type(payload_json, '$.promptSequence') IS NULL \
                 AND json_extract(payload_json, '$.prompt') = :prompt) \
                 THEN json_set(:payload, '$.prompt', '', '$.promptSequence', CAST(:hint AS INTEGER)) \
                 ELSE :payload END"
            }
            _ => ":payload",
        };
        let returning = if hint.is_some() {
            "RETURNING sequence, json_type(payload_json, '$.promptSequence') IS NULL"
        } else {
            "RETURNING sequence, 1"
        };
        let sql = format!(
            "INSERT INTO orchestration_events (event_id, aggregate_kind, stream_id, stream_version, \
             event_type, occurred_at, command_id, causation_event_id, correlation_id, actor_kind, \
             payload_json, metadata_json, application_event_version) \
             VALUES (:id, 'thread', :thread, COALESCE((SELECT MAX(stream_version) + 1 \
             FROM orchestration_events WHERE aggregate_kind = 'thread' AND stream_id = :thread), 0), \
             :type, :occurred, :command, NULL, :command, :actor, {stored_payload}, :metadata, 2) {returning}"
        );
        let mut metadata = Map::new();
        for key in ["runId", "nodeId", "driver", "providerInstanceId", "rawEventId"] {
            if let Some(v) = event.get(key).filter(|v| !v.is_null()) {
                metadata.insert(key.to_owned(), v.clone());
            }
        }
        let actor = if event.get("rawEventId").is_none_or(Value::is_null) {
            "server"
        } else {
            "provider"
        };
        let metadata = Value::Object(metadata).to_string();
        let mut statement = db.prepare(&sql)?;
        let named = |name: &str| format!(":{name}");
        let mut binds: Vec<(String, Box<dyn rusqlite::ToSql>)> = vec![
            (named("id"), Box::new(text("id").unwrap_or_default().to_owned())),
            (named("thread"), Box::new(text("threadId").unwrap_or_default().to_owned())),
            (named("type"), Box::new(text("type").unwrap_or_default().to_owned())),
            (named("occurred"), Box::new(text("occurredAt").unwrap_or_default().to_owned())),
            (named("command"), Box::new(command_id.map(str::to_owned))),
            (named("actor"), Box::new(actor)),
            (named("payload"), Box::new(payload_json)),
            (named("metadata"), Box::new(metadata)),
        ];
        if let (Some(h), Some(p)) = (hint, subagent) {
            binds.push((named("hint"), Box::new(h)));
            binds.push((named("prompt"), Box::new(p.get("prompt").map(plain_string).unwrap_or_default())));
        }
        let refs: Vec<(&str, &dyn rusqlite::ToSql)> =
            binds.iter().map(|(k, v)| (k.as_str(), v.as_ref())).collect();
        let (sequence, stores_full): (i64, i64) =
            statement.query_row(refs.as_slice(), |row| Ok((row.get(0)?, row.get(1)?)))?;
        if let Some(key) = prompt_key {
            self.hints.retain(|(k, _)| *k != key);
            let seq = match hint {
                Some(h) if stores_full != 1 => h,
                _ => sequence,
            };
            self.hints.push_back((key, seq));
            if self.hints.len() > PROMPT_HINTS {
                self.hints.pop_front();
            }
        }
        Ok(sequence)
    }
}

/// A JSON scalar as the string template literal `${value}` would print it.
fn plain_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}


/// What `readApplicationRows` selects: the thread events, or every application event.
#[derive(Default, Clone)]
pub struct ReadFilter {
    pub after: i64,
    pub through: Option<i64>,
    pub thread: Option<String>,
    pub command: Option<String>,
    pub event_type: Option<String>,
    /// Thread (v2) events only, as `readAgentEvents` asks; otherwise project events too.
    pub only_agent: bool,
    pub limit: Option<i64>,
}

/// `restoredPayloadJson`: a subagent row that points at an anchor gets the anchor's prompt back.
const RESTORED_PAYLOAD: &str = "CASE \
    WHEN e.event_type IN ('subagent.updated', 'turn-item.updated') \
      AND json_type(e.payload_json, '$.promptSequence') = 'integer' \
    THEN json_set(json_remove(e.payload_json, '$.promptSequence'), '$.prompt', \
      (SELECT json_extract(anchor.payload_json, '$.prompt') FROM orchestration_events AS anchor \
       WHERE anchor.sequence = json_extract(e.payload_json, '$.promptSequence'))) \
    ELSE e.payload_json END";

/// The application events after `filter.after`, as stored-event JSON that decodes through the
/// `domainEvent` (thread) or `projectEvent` roots: `{sequence, commandId, kind, event}`.
pub fn read_events(db: &Connection, filter: &ReadFilter) -> rusqlite::Result<Vec<Value>> {
    let limit = filter.limit.map_or(i64::MAX, |l| l.max(0));
    if limit == 0 {
        return Ok(Vec::new());
    }
    let scope = if filter.only_agent {
        "e.application_event_version = 2 AND e.aggregate_kind = 'thread'"
    } else {
        "(e.aggregate_kind = 'project' OR (e.application_event_version = 2 AND e.aggregate_kind = 'thread'))"
    };
    let sql = format!(
        "SELECT e.sequence, e.event_id, e.command_id, e.aggregate_kind, e.stream_id, e.event_type, \
         e.occurred_at, {RESTORED_PAYLOAD}, e.metadata_json, e.causation_event_id, e.correlation_id \
         FROM orchestration_events AS e \
         WHERE e.sequence > :after AND e.sequence <= :through AND {scope} \
         AND (:thread IS NULL OR e.stream_id = :thread) \
         AND (:command IS NULL OR e.command_id = :command) \
         AND (:type IS NULL OR e.event_type = :type) \
         ORDER BY e.sequence ASC LIMIT :limit"
    );
    let mut statement = db.prepare(&sql)?;
    let rows = statement.query_map(
        rusqlite::named_params! {
            ":after": filter.after,
            ":through": filter.through.unwrap_or(9_007_199_254_740_991),
            ":thread": filter.thread,
            ":command": filter.command,
            ":type": filter.event_type,
            ":limit": limit,
        },
        |row| {
            let text = |i: usize| row.get::<_, Option<String>>(i);
            Ok((
                row.get::<_, i64>(0)?,
                text(1)?.unwrap_or_default(),
                text(2)?,
                text(3)?.unwrap_or_default(),
                text(4)?.unwrap_or_default(),
                text(5)?.unwrap_or_default(),
                text(6)?.unwrap_or_default(),
                text(7)?.unwrap_or_default(),
                text(8)?.unwrap_or_default(),
                text(9)?,
                text(10)?,
            ))
        },
    )?;
    let mut out = Vec::new();
    for row in rows {
        let (sequence, id, command, kind, stream, ty, occurred, payload, metadata, causation, correlation) = row?;
        let payload: Value = serde_json::from_str(&payload).unwrap_or(Value::Null);
        let metadata: Value = serde_json::from_str(&metadata).unwrap_or(Value::Null);
        let event = if kind == "project" {
            json!({
                "sequence": sequence, "eventId": id, "type": ty, "aggregateKind": kind,
                "aggregateId": stream, "occurredAt": occurred, "commandId": command,
                "causationEventId": causation, "correlationId": correlation,
                "payload": payload, "metadata": metadata,
            })
        } else {
            let mut event = Map::new();
            event.insert("id".into(), id.into());
            event.insert("threadId".into(), stream.into());
            event.insert("type".into(), ty.into());
            event.insert("occurredAt".into(), occurred.into());
            event.insert("payload".into(), payload);
            if let Value::Object(meta) = metadata {
                for key in ["runId", "nodeId", "driver", "providerInstanceId", "rawEventId"] {
                    if let Some(v) = meta.get(key).filter(|v| !v.is_null()) {
                        event.insert(key.into(), v.clone());
                    }
                }
            }
            Value::Object(event)
        };
        out.push(json!({ "sequence": sequence, "commandId": command, "kind": kind, "event": event }));
    }
    Ok(out)
}

fn max_sequence(db: &Connection, sql: &str, params: impl rusqlite::Params) -> rusqlite::Result<i64> {
    Ok(db.query_row(sql, params, |r| r.get::<_, Option<i64>>(0))?.unwrap_or(0))
}

/// `latestAgentSequence`: the newest thread event, of one thread when `thread` is given.
pub fn latest_agent_sequence(db: &Connection, thread: Option<&str>) -> rusqlite::Result<i64> {
    max_sequence(
        db,
        "SELECT MAX(sequence) FROM orchestration_events WHERE application_event_version = 2 \
         AND aggregate_kind = 'thread' AND (?1 IS NULL OR stream_id = ?1)",
        [thread],
    )
}

/// `latestApplicationSequence`: the newest project or thread event.
pub fn latest_application_sequence(db: &Connection) -> rusqlite::Result<i64> {
    max_sequence(
        db,
        "SELECT MAX(sequence) FROM orchestration_events WHERE aggregate_kind = 'project' \
         OR (application_event_version = 2 AND aggregate_kind = 'thread')",
        [],
    )
}

/// `prunedThroughSequence`: replay from a cursor below this misses pruned events.
pub fn pruned_through_sequence(db: &Connection) -> rusqlite::Result<i64> {
    Ok(db
        .query_row(
            "SELECT last_sequence FROM orchestration_v2_projection_metadata WHERE projection_name = 'event-log-pruned-through'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0))
}

/// `getAgentReplayStats`: count, bytes and whether `thread.created` is in the first
/// `max_events + 1` events of a thread's range.
pub fn agent_replay_stats(
    db: &Connection,
    thread: &str,
    after: i64,
    through: i64,
    max_events: f64,
) -> rusqlite::Result<(i64, i64, bool)> {
    let limit = max_events.floor().max(0.0) as i64 + 1;
    let sql = format!(
        "SELECT COUNT(*), COALESCE(SUM(octet_length(payload_json)), 0), COALESCE(MAX(event_type = 'thread.created'), 0) \
         FROM (SELECT {RESTORED_PAYLOAD} AS payload_json, e.event_type AS event_type FROM orchestration_events AS e \
         WHERE e.aggregate_kind = 'thread' AND e.stream_id = ?1 AND e.application_event_version = 2 \
         AND e.sequence > ?2 AND e.sequence <= ?3 ORDER BY e.sequence ASC LIMIT ?4)"
    );
    db.query_row(&sql, rusqlite::params![thread, after, through, limit], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0))
    })
}

/// `getReplayStats`: count and bytes of every application event in a range.
pub fn replay_stats(db: &Connection, after: i64, through: i64) -> rusqlite::Result<(i64, i64)> {
    let sql = format!(
        "SELECT COUNT(*), COALESCE(SUM(octet_length({RESTORED_PAYLOAD})), 0) FROM orchestration_events AS e \
         WHERE e.sequence > ?1 AND e.sequence <= ?2 \
         AND (e.aggregate_kind = 'project' OR (e.application_event_version = 2 AND e.aggregate_kind = 'thread'))"
    );
    db.query_row(&sql, rusqlite::params![after, through], |r| Ok((r.get(0)?, r.get(1)?)))
}

impl EventStore {
    /// `appendProjectEvent`: `event` is a typed project event (`projectEvent` root); its
    /// `sequence` is ignored. The stored payload is the typed one with `projectIcon` encoded.
    pub fn append_project_event(&self, db: &Connection, event: &Value) -> Result<i64, AppendError> {
        let encoded = schemas().encode("projectEvent", event).map_err(AppendError::Encode)?;
        let text = |value: &Value, key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
        let mut payload = event.get("payload").cloned().unwrap_or(Value::Null);
        let ty = text(event, "type").unwrap_or_default();
        if ty != "project.deleted"
            && let Some(icon) = payload.get("projectIcon").filter(|i| !i.is_null())
            && icon.as_bool() != Some(false)
            && let Some(stored) = encoded.get("payload").and_then(|p| p.get("projectIcon"))
            && let Some(obj) = payload.as_object_mut()
        {
            obj.insert("projectIcon".into(), stored.clone());
        }
        let command = text(event, "commandId");
        let metadata = event.get("metadata").cloned().unwrap_or(Value::Null);
        let actor = if command.as_deref().is_some_and(|c| c.starts_with("provider:")) {
            "provider"
        } else if command.as_deref().is_some_and(|c| c.starts_with("server:")) {
            "server"
        } else if ["providerTurnId", "providerItemId", "adapterKey"]
            .iter()
            .any(|k| metadata.get(k).is_some_and(|v| !v.is_null()))
        {
            "provider"
        } else if command.is_none() {
            "server"
        } else {
            "client"
        };
        let sequence = db.query_row(
            "INSERT INTO orchestration_events (event_id, aggregate_kind, stream_id, stream_version, event_type, \
             occurred_at, command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json, \
             application_event_version) VALUES (?1, 'project', ?2, COALESCE((SELECT stream_version + 1 \
             FROM orchestration_events WHERE aggregate_kind = 'project' AND stream_id = ?2 \
             ORDER BY stream_version DESC LIMIT 1), 0), ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 2) RETURNING sequence",
            rusqlite::params![
                text(event, "eventId"),
                text(event, "aggregateId"),
                ty,
                text(event, "occurredAt"),
                command,
                text(event, "causationEventId"),
                text(event, "correlationId"),
                actor,
                payload.to_string(),
                metadata.to_string(),
            ],
            |r| r.get::<_, i64>(0),
        )?;
        Ok(sequence)
    }
}

/// A row of `orchestration_command_receipts`, as the original's repository returns it
/// (`commandId, aggregateKind, aggregateId, commandType, acceptedAt, resultSequence, status, error`).
/// shortcut: the original validates the receipt with its schema first; callers here pass typed values.
fn receipt_params(r: &Value) -> [rusqlite::types::Value; 8] {
    let t = |k: &str| rusqlite::types::Value::Text(r[k].as_str().expect(k).to_owned());
    [
        t("commandId"),
        t("aggregateKind"),
        t("aggregateId"),
        t("commandType"),
        t("acceptedAt"),
        rusqlite::types::Value::Integer(r["resultSequence"].as_i64().expect("resultSequence")),
        t("status"),
        r["error"].as_str().map_or(rusqlite::types::Value::Null, |e| rusqlite::types::Value::Text(e.to_owned())),
    ]
}

const RECEIPT_COLUMNS: &str = "command_id, aggregate_kind, aggregate_id, command_type, accepted_at, result_sequence, status, error";

/// `insertIfAbsent`: true when the receipt was new.
pub fn receipt_insert_if_absent(db: &Connection, receipt: &Value) -> rusqlite::Result<bool> {
    let n = db.execute(
        &format!("INSERT INTO orchestration_command_receipts ({RECEIPT_COLUMNS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(command_id) DO NOTHING"),
        rusqlite::params_from_iter(receipt_params(receipt)),
    )?;
    Ok(n == 1)
}

/// `upsert`: replaces every column of an existing receipt.
pub fn receipt_upsert(db: &Connection, receipt: &Value) -> rusqlite::Result<()> {
    db.execute(
        &format!(
            "INSERT INTO orchestration_command_receipts ({RECEIPT_COLUMNS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) \
             ON CONFLICT (command_id) DO UPDATE SET aggregate_kind = excluded.aggregate_kind, aggregate_id = excluded.aggregate_id, \
             command_type = excluded.command_type, accepted_at = excluded.accepted_at, result_sequence = excluded.result_sequence, \
             status = excluded.status, error = excluded.error"
        ),
        rusqlite::params_from_iter(receipt_params(receipt)),
    )?;
    Ok(())
}

/// `getByCommandId`: the receipt, or None.
pub fn receipt_get(db: &Connection, command_id: &str) -> rusqlite::Result<Option<Value>> {
    use rusqlite::OptionalExtension;
    db.query_row(
        &format!("SELECT {RECEIPT_COLUMNS} FROM orchestration_command_receipts WHERE command_id = ?1"),
        [command_id],
        |r| {
            Ok(json!({
                "commandId": r.get::<_, String>(0)?, "aggregateKind": r.get::<_, String>(1)?,
                "aggregateId": r.get::<_, String>(2)?, "commandType": r.get::<_, String>(3)?,
                "acceptedAt": r.get::<_, String>(4)?, "resultSequence": r.get::<_, i64>(5)?,
                "status": r.get::<_, String>(6)?, "error": r.get::<_, Option<String>>(7)?,
            }))
        },
    )
    .optional()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn supported(kind: &str, event: &Value) -> Option<Value> {
        let root = if kind == "project" { "projectEvent" } else { "domainEvent" };
        let typed = schemas().decode_json(root, &event.to_string()).ok()?;
        schemas().encode(root, &typed).ok()?;
        Some(typed)
    }

    /// Run by `scripts/check-event-store.mjs`: which sampled events Rust can decode and encode.
    #[test]
    #[ignore = "needs T3_EVENTS_IN and T3_EVENTS_OUT from scripts/check-event-store.mjs"]
    fn supported_events() {
        let events: Vec<Value> = serde_json::from_str(
            &std::fs::read_to_string(std::env::var("T3_EVENTS_IN").expect("T3_EVENTS_IN")).unwrap(),
        )
        .unwrap();
        let keep: Vec<usize> = (0..events.len())
            .filter(|i| supported(events[*i]["kind"].as_str().unwrap(), &events[*i]["event"]).is_some())
            .collect();
        std::fs::write(std::env::var("T3_EVENTS_OUT").expect("T3_EVENTS_OUT"), serde_json::to_string(&keep).unwrap()).unwrap();
    }

    fn same(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
            (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(v, w)| same(v, w)),
            (Value::Object(x), Value::Object(y)) => {
                x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
            }
            _ => a == b,
        }
    }

    /// A read result as the oracle writes the original's: `{kind, sequence, commandId?, event}`
    /// with the event decoded and encoded back through its root.
    fn wire(item: &Value) -> Value {
        let kind = item["kind"].as_str().unwrap();
        let root = if kind == "project" { "projectEvent" } else { "domainEvent" };
        let typed = schemas().decode(root, &item["event"]).expect("a stored row decodes");
        let event = schemas().encode(root, &typed).expect("and encodes");
        if kind == "project" {
            json!({ "kind": kind, "sequence": item["sequence"], "event": event })
        } else {
            json!({ "kind": kind, "sequence": item["sequence"], "commandId": item["commandId"], "event": event })
        }
    }

    fn answer(db: &Connection, q: &Value) -> Value {
        let int = |k: &str| q[k].as_i64();
        if let Some(read) = q["read"].as_str() {
            let filter = ReadFilter {
                after: int("after").unwrap_or(0),
                through: int("through"),
                thread: q["thread"].as_str().map(str::to_owned),
                command: q["command"].as_str().map(str::to_owned),
                event_type: q["eventType"].as_str().map(str::to_owned),
                only_agent: read == "agent",
                limit: int("limit"),
            };
            return Value::Array(read_events(db, &filter).unwrap().iter().map(wire).collect());
        }
        match q["scalar"].as_str().unwrap() {
            "latestAgent" => json!(latest_agent_sequence(db, q["thread"].as_str()).unwrap()),
            "latestApplication" => json!(latest_application_sequence(db).unwrap()),
            "pruned" => json!(pruned_through_sequence(db).unwrap()),
            "agentStats" => {
                let (count, bytes, create) = agent_replay_stats(
                    db,
                    q["thread"].as_str().unwrap(),
                    int("after").unwrap(),
                    int("through").unwrap(),
                    q["maxEvents"].as_f64().unwrap(),
                )
                .unwrap();
                json!({ "eventCount": count, "rawPayloadBytes": bytes, "hasCreateEvent": create })
            }
            _ => {
                let (count, bytes) = replay_stats(db, int("after").unwrap(), int("through").unwrap()).unwrap();
                json!({ "eventCount": count, "rawPayloadBytes": bytes })
            }
        }
    }

    /// Run by `scripts/check-event-store.mjs`: the original's rows and answers for the same batches.
    #[test]
    #[ignore = "needs T3_EVENTS_ORACLE from scripts/check-event-store.mjs"]
    fn event_store_matches_original() {
        let oracle: Value = serde_json::from_str(
            &std::fs::read_to_string(std::env::var("T3_EVENTS_ORACLE").expect("T3_EVENTS_ORACLE")).unwrap(),
        )
        .unwrap();
        let dir = std::env::temp_dir().join(format!("t3-event-store-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = crate::persistence::open_writer(&dir.join("statev2.sqlite")).unwrap();
        let mut store = EventStore::default();
        for batch in oracle["batches"].as_array().unwrap() {
            if let Some(project) = batch.get("project") {
                let typed = supported("project", project).expect("the filter kept only supported events");
                store.append_project_event(&db, &typed).expect("append project event");
                continue;
            }
            let events: Vec<Value> = batch["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| supported("thread", e).expect("the filter kept only supported events"))
                .collect();
            store.append_agent_events(&db, batch["commandId"].as_str(), &events).expect("append");
        }
        let mut receipt_failures = Vec::new();
        for (op, want) in oracle["receiptOps"].as_array().unwrap().iter().zip(oracle["receiptAnswers"].as_array().unwrap()) {
            let got = match op["op"].as_str().unwrap() {
                "insert" => json!(receipt_insert_if_absent(&db, &op["receipt"]).unwrap()),
                "upsert" => {
                    receipt_upsert(&db, &op["receipt"]).unwrap();
                    Value::Null
                }
                _ => receipt_get(&db, op["commandId"].as_str().unwrap()).unwrap().unwrap_or(Value::Null),
            };
            if !same(&got, want) {
                receipt_failures.push(format!("receipt op {op}: rust {got} vs original {want}"));
            }
        }
        let mut stmt = db.prepare("SELECT command_id FROM orchestration_command_receipts ORDER BY command_id").unwrap();
        let ids: Vec<String> = stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        let want_ids: Vec<String> = oracle["receiptRows"].as_array().unwrap().iter().map(|r| r["command_id"].as_str().unwrap().to_owned()).collect();
        if ids != want_ids {
            receipt_failures.push(format!("receipt rows {ids:?} vs {want_ids:?}"));
        }
        for row in oracle["receiptRows"].as_array().unwrap() {
            let mine = receipt_get(&db, row["command_id"].as_str().unwrap()).unwrap().unwrap();
            for (k, c) in [("aggregateKind", "aggregate_kind"), ("aggregateId", "aggregate_id"), ("commandType", "command_type"), ("acceptedAt", "accepted_at"), ("resultSequence", "result_sequence"), ("status", "status"), ("error", "error")] {
                if mine[k] != row[c] {
                    receipt_failures.push(format!("receipt {} {c}: rust {} vs original {}", row["command_id"], mine[k], row[c]));
                }
            }
        }
        for f in &receipt_failures {
            eprintln!("{f}");
        }
        assert!(receipt_failures.is_empty());
        if let Some(pruned) = oracle["prunedThrough"].as_i64().filter(|p| *p > 0) {
            db.execute(
                "INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at) \
                 VALUES ('event-log-pruned-through', 1, ?1, '2026-01-01T00:00:00.000Z')",
                [pruned],
            )
            .unwrap();
        }
        let mut statement = db
            .prepare(
                "SELECT sequence, event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at, \
                 command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json, \
                 application_event_version FROM orchestration_events ORDER BY sequence",
            )
            .unwrap();
        let names: Vec<String> = statement.column_names().map(str::to_owned).collect();
        let rows: Vec<Value> = statement
            .query_map([], |row| {
                let mut out = Map::new();
                for (i, name) in names.iter().enumerate() {
                    let v: rusqlite::types::Value = row.get(i)?;
                    out.insert(
                        name.clone(),
                        match v {
                            rusqlite::types::Value::Null => Value::Null,
                            rusqlite::types::Value::Integer(n) => Value::from(n),
                            rusqlite::types::Value::Real(f) => Value::from(f),
                            rusqlite::types::Value::Text(t) => Value::String(t),
                            rusqlite::types::Value::Blob(_) => Value::Null,
                        },
                    );
                }
                Ok(Value::Object(out))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let expected = oracle["rows"].as_array().unwrap();
        let mut failures = Vec::new();
        if rows.len() != expected.len() {
            failures.push(format!("{} rows, the original has {}", rows.len(), expected.len()));
        }
        for (mine, theirs) in rows.iter().zip(expected) {
            for (key, want) in theirs.as_object().unwrap() {
                let got = &mine[key];
                // The JSON columns compare as values: Rust writes keys sorted, JS in insertion order.
                let equal = if key.ends_with("_json") {
                    match (got.as_str(), want.as_str()) {
                        (Some(g), Some(w)) => same(
                            &serde_json::from_str::<Value>(g).unwrap_or(Value::Null),
                            &serde_json::from_str::<Value>(w).unwrap_or(Value::Null),
                        ),
                        _ => got == want,
                    }
                } else {
                    got == want
                };
                if !equal {
                    failures.push(format!("sequence {} {key}: rust {got} vs original {want}", theirs["sequence"]));
                }
            }
        }
        let queries = oracle["queries"].as_array().unwrap();
        let answers = oracle["answers"].as_array().unwrap();
        let mut nonempty = 0;
        for (q, want) in queries.iter().zip(answers) {
            let got = answer(&db, q);
            if got.as_array().is_some_and(|a| !a.is_empty()) {
                nonempty += 1;
            }
            if !same(&got, want) {
                let clip = |v: &Value| v.to_string().chars().take(300).collect::<String>();
                failures.push(format!("query {q}: rust {} vs original {}", clip(&got), clip(want)));
            }
        }
        for failure in failures.iter().take(15) {
            eprintln!("{failure}");
        }
        eprintln!(
            "{} rows and {} queries match ({nonempty} non-empty reads)",
            rows.len(),
            queries.len()
        );
        assert!(failures.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
