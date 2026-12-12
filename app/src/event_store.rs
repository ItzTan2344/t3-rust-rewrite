//! `OrchestrationEventStore.appendAgentEvents` in Rust (ADR-043): the thread-event half of the
//! event log. Nothing serves from it yet (ADR-040); `scripts/check-event-store.mjs` appends the
//! same events with the original and compares every row.

use std::collections::VecDeque;

use rusqlite::Connection;
use serde_json::{Map, Value};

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
            let tx = db.unchecked_transaction()?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn supported(event: &Value) -> Option<Value> {
        let typed = schemas().decode_json("domainEvent", &event.to_string()).ok()?;
        schemas().encode("domainEvent", &typed).ok()?;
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
        let keep: Vec<usize> = (0..events.len()).filter(|i| supported(&events[*i]).is_some()).collect();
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

    /// Run by `scripts/check-event-store.mjs`: the original's rows for the same batches.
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
            let events: Vec<Value> = batch["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| supported(e).expect("the filter kept only supported events"))
                .collect();
            store
                .append_agent_events(&db, batch["commandId"].as_str(), &events)
                .expect("append");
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
        for failure in failures.iter().take(15) {
            eprintln!("{failure}");
        }
        eprintln!("{}/{} rows match", rows.len().saturating_sub(failures.len()), expected.len());
        let _ = Path::new("");
        assert!(failures.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
