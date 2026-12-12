//! `ProjectionStore.apply` in Rust (ADR-044): the writes a committed domain event makes to the
//! `orchestration_v2_projection_*` tables. Nothing serves from it yet (ADR-040);
//! `scripts/check-projection-writer.mjs` applies the same events with the original and compares
//! the tables. Slice 1: the `thread.*` events that upsert the thread row.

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
    if !is_thread_upsert(kind) {
        return Err(ApplyError::Unsupported(kind.to_owned()));
    }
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
                    .is_some_and(|typed| schemas().encode("domainEvent", &typed).is_ok() && is_thread_upsert(events[*i]["type"].as_str().unwrap_or_default()) && {
                        // Probe against a scratch table state: a failure to write is not support.
                        apply(&db, &typed).is_ok()
                    })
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
