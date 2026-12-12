//! `EventSink.commitCommand` for thread commands: reserve the command's receipt, append its events,
//! project them, queue its effects and finish the receipt in one transaction (ADR-040, ADR-046).
//! Not called by the server yet: the publish step after the commit (live hubs, run outcomes,
//! effect-worker wake-ups), the provider batch path and `updateDelegatedCompletionOnlyRunId` wait
//! for the live dispatch loop. Proof: `scripts/check-commit-command.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use std::collections::HashMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::event_store::{AppendError, EventStore, ReadFilter, latest_agent_sequence, read_events, receipt_get, receipt_insert_if_absent, receipt_upsert};
use crate::maintenance::record_projected_sequence;
use crate::persistence::Scope;
use crate::projection_writer::{self, ApplyError};

#[derive(Debug)]
pub enum CommitError {
    Sqlite(rusqlite::Error),
    Append(AppendError),
    Apply(ApplyError),
    /// The original dies here: the command's events and effects are both empty.
    NoEvents(String),
    /// The receipt the original just found is gone, or no position was allocated.
    Missing(&'static str),
    Unported(&'static str),
}

impl From<rusqlite::Error> for CommitError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

pub struct CommandCommit<'a> {
    pub command_id: &'a str,
    pub thread_id: &'a str,
    pub command_type: &'a str,
    pub accepted_at: &'a str,
    /// Typed domain events, as `schemas().decode("domainEvent", ..)` returns them.
    pub events: &'a [Value],
    /// `{ id, commandId, threadId, request, availableAt? }`; `request` is stored as its JSON text.
    /// shortcut: the original encodes it through the effect request schema; callers pass the encoded form.
    pub effects: &'a [Value],
    /// `cancelUnsettledEffects`: effect types and the reason to record.
    pub cancel_unsettled: Option<(&'a [&'a str], &'a str)>,
    /// The wall clock the original reads inside the transaction (effect rows, the projected marker).
    pub now: &'a str,
}

pub struct Committed {
    pub receipt: Value,
    /// `(sequence, event)` of the events this command appended, or of an earlier commit of its id.
    pub stored: Vec<(i64, Value)>,
    pub committed: bool,
    pub cancelled_effect_ids: Vec<String>,
}

/// `TurnItemPositionStore.allocate`.
#[allow(clippy::too_many_arguments)]
fn allocate(db: &Connection, thread_id: &str, item_id: &str, run_id: Option<&str>, supplied_run_ordinal: Option<i64>, keep_existing: bool, move_to_end: bool) -> Result<i64, CommitError> {
    let ordinal_of = |db: &Connection| -> rusqlite::Result<Option<i64>> {
        db.query_row("SELECT ordinal FROM orchestration_v2_turn_item_positions WHERE thread_id = ?1 AND turn_item_id = ?2 LIMIT 1", [thread_id, item_id], |r| r.get(0)).optional()
    };
    let existing = ordinal_of(db)?;
    let run_ordinal = match (run_id, supplied_run_ordinal) {
        (_, Some(ordinal)) => Some(ordinal),
        (Some(run), None) => db.query_row("SELECT ordinal FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND run_id = ?2 LIMIT 1", [thread_id, run], |r| r.get(0)).optional()?,
        (None, None) => None,
    };
    let lower = run_ordinal.map_or(0, |o| o * 1_000_000);
    let upper = run_ordinal.map_or(999_999, |_| lower + 999_999);
    if let Some(current) = existing {
        // A steer that missed its turn starts the next run; it moves into that run's range.
        if !move_to_end && (keep_existing || run_ordinal.is_none() || (current >= lower && current <= upper)) {
            return Ok(current);
        }
        db.execute(
            "UPDATE orchestration_v2_turn_item_positions SET ordinal = (SELECT CASE WHEN MAX(ordinal) = ?3 THEN ?3 ELSE COALESCE(MAX(ordinal), ?4) + 1 END \
             FROM orchestration_v2_turn_item_positions WHERE thread_id = ?1 AND ordinal >= ?4 AND ordinal <= ?5) WHERE thread_id = ?1 AND turn_item_id = ?2",
            params![thread_id, item_id, current, lower, upper],
        )?;
    } else {
        db.execute(
            "INSERT INTO orchestration_v2_turn_item_positions (thread_id, turn_item_id, ordinal) \
             SELECT ?1, ?2, COALESCE(MAX(ordinal), ?3) + 1 FROM orchestration_v2_turn_item_positions \
             WHERE thread_id = ?1 AND ordinal >= ?3 AND ordinal <= ?4 ON CONFLICT(thread_id, turn_item_id) DO NOTHING",
            params![thread_id, item_id, lower, upper],
        )?;
    }
    ordinal_of(db)?.ok_or(CommitError::Missing("Position allocation returned no row."))
}

/// `EventSink.normalizeEvents` (without a `moveTurnItemToEnd`): turn items take their stored position.
fn normalize_events(db: &Connection, events: &[Value]) -> Result<Vec<Value>, CommitError> {
    let run_ordinals: HashMap<&str, i64> = events
        .iter()
        .filter(|e| matches!(e["type"].as_str(), Some("run.created" | "run.updated")))
        .filter_map(|e| Some((e["payload"]["id"].as_str()?, e["payload"]["ordinal"].as_i64()?)))
        .collect();
    events
        .iter()
        .map(|event| {
            if event["type"] != "turn-item.updated" {
                return Ok(event.clone());
            }
            let item = &event["payload"];
            let run = item["runId"].as_str();
            let ordinal = allocate(
                db,
                item["threadId"].as_str().unwrap_or_default(),
                item["id"].as_str().unwrap_or_default(),
                run,
                run.and_then(|r| run_ordinals.get(r).copied()),
                item["status"] == "pending",
                false,
            )?;
            let mut out = event.clone();
            if item["ordinal"].as_i64() != Some(ordinal) {
                out["payload"]["ordinal"] = json!(ordinal);
            }
            Ok(out)
        })
        .collect()
}

fn thread_receipt(c: &CommandCommit, sequence: i64, status: &str, error: Option<&str>) -> Value {
    json!({
        "commandId": c.command_id, "aggregateKind": "thread", "aggregateId": c.thread_id, "commandType": c.command_type,
        "acceptedAt": c.accepted_at, "resultSequence": sequence, "status": status, "error": error,
    })
}

/// `EffectOutbox.enqueue`.
fn enqueue(db: &Connection, effects: &[Value], now: &str) -> rusqlite::Result<()> {
    for effect in effects {
        db.execute(
            "INSERT INTO orchestration_v2_effect_outbox (effect_id, command_id, thread_id, effect_type, payload_json, status, attempt_count, available_at, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6, ?7, ?7) ON CONFLICT(effect_id) DO NOTHING",
            params![
                effect["id"].as_str(), effect["commandId"].as_str(), effect["threadId"].as_str(), effect["request"]["type"].as_str(),
                effect["request"].to_string(), effect["availableAt"].as_str().unwrap_or(now), now,
            ],
        )?;
    }
    Ok(())
}

/// `EffectOutbox.cancelUnsettled`: the ids it cancelled.
fn cancel_unsettled(db: &Connection, thread_id: &str, types: &[&str], reason: &str, now: &str) -> rusqlite::Result<Vec<String>> {
    if types.is_empty() {
        return Ok(Vec::new());
    }
    let marks = vec!["?"; types.len()].join(",");
    let mut statement = db.prepare(&format!(
        "UPDATE orchestration_v2_effect_outbox SET status = 'cancelled', lease_owner = NULL, completed_at = ?1, updated_at = ?1, last_error = ?2 \
         WHERE thread_id = ?3 AND status IN ('pending', 'running') AND effect_type IN ({marks}) RETURNING effect_id"
    ))?;
    let args = [now, reason, thread_id].into_iter().chain(types.iter().copied());
    statement.query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(0))?.collect()
}

/// `commitCommand`'s transaction (the publish after it is the caller's).
pub fn commit_command(db: &Connection, store: &mut EventStore, c: &CommandCommit) -> Result<Committed, CommitError> {
    let hints = store.snapshot_hints();
    let result = (|| {
        let tx = Scope::new(db)?;
        let reserved = receipt_insert_if_absent(&tx, &thread_receipt(c, 0, "accepted", None))?;
        if !reserved {
            let receipt = receipt_get(&tx, c.command_id)?.ok_or(CommitError::Missing("Command receipt disappeared during its transaction."))?;
            let filter = ReadFilter { command: Some(c.command_id.to_owned()), only_agent: true, ..Default::default() };
            let stored = read_events(&tx, &filter)?.into_iter().map(|e| (e["sequence"].as_i64().unwrap_or_default(), e["event"].clone())).collect();
            return Ok(Committed { receipt, stored, committed: false, cancelled_effect_ids: Vec::new() });
        }
        // Planning does not lock the source. Once deletion commits, maintenance can remove its checkpoints.
        if c.command_type == "thread.fork" {
            for event in c.events {
                if event["type"] != "thread.created" || event["payload"]["forkedFrom"]["type"] != "run" {
                    continue;
                }
                let source = event["payload"]["forkedFrom"]["threadId"].as_str().unwrap_or_default();
                let alive = tx.query_row("SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?1 AND deleted_at IS NULL", [source], |_| Ok(())).optional()?;
                if alive.is_none() {
                    let sequence = latest_agent_sequence(&tx, Some(c.thread_id))?;
                    let receipt = thread_receipt(c, sequence, "rejected", Some("Cannot fork a missing or deleted thread."));
                    receipt_upsert(&tx, &receipt)?;
                    tx.commit()?;
                    return Ok(Committed { receipt, stored: Vec::new(), committed: false, cancelled_effect_ids: Vec::new() });
                }
            }
        }
        let normalized = normalize_events(&tx, c.events)?;
        let sequences = store.append_agent_events(&tx, Some(c.command_id), &normalized).map_err(CommitError::Append)?;
        let sequence = match sequences.last() {
            Some(last) => *last,
            None if c.effects.is_empty() => return Err(CommitError::NoEvents(c.command_id.to_owned())),
            // A Stop that changes nothing can still queue the stop of its delegated tasks.
            None => latest_agent_sequence(&tx, Some(c.thread_id))?,
        };
        for event in &normalized {
            projection_writer::apply(&tx, event).map_err(CommitError::Apply)?;
        }
        if let Some(last) = sequences.last() {
            record_projected_sequence(&tx, *last, c.now)?;
        }
        enqueue(&tx, c.effects, c.now)?;
        let receipt = thread_receipt(c, sequence, "accepted", None);
        receipt_upsert(&tx, &receipt)?;
        let cancelled = match c.cancel_unsettled {
            Some((types, reason)) => cancel_unsettled(&tx, c.thread_id, types, reason, c.now)?,
            None => Vec::new(),
        };
        tx.commit()?;
        Ok(Committed { receipt, stored: sequences.into_iter().zip(normalized).collect(), committed: true, cancelled_effect_ids: cancelled })
    })();
    if result.is_err() {
        store.restore_hints(hints);
    }
    result
}

/// `commitRejectedCommand`: the receipt that stands for a command refused before it committed
/// (an earlier receipt of the same id wins).
pub fn commit_rejected_command(db: &Connection, command_id: &str, thread_id: &str, command_type: &str, rejected_at: &str, error: &str) -> Result<Value, CommitError> {
    let tx = Scope::new(db)?;
    let receipt = json!({
        "commandId": command_id, "aggregateKind": "thread", "aggregateId": thread_id, "commandType": command_type,
        "acceptedAt": rejected_at, "resultSequence": latest_agent_sequence(&tx, Some(thread_id))?, "status": "rejected", "error": error,
    });
    let out = if receipt_insert_if_absent(&tx, &receipt)? { receipt } else { receipt_get(&tx, command_id)?.unwrap_or(receipt) };
    tx.commit()?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::schemas;

    /// Runs `T3_COMMIT_STEPS` on the database copy `T3_COMMIT_DB` and writes one result per step to
    /// `T3_COMMIT_OUT`: the receipt, the sequences, `committed`, the cancelled count; or `{error}`
    /// where Rust declines (an event its schema cannot decode, an unported projection).
    #[test]
    #[ignore = "driven by scripts/check-commit-command.mjs"]
    fn commit_command_steps() {
        let (Ok(db), Ok(steps), Ok(out)) = (std::env::var("T3_COMMIT_DB"), std::env::var("T3_COMMIT_STEPS"), std::env::var("T3_COMMIT_OUT")) else { return };
        let db = Connection::open(db).unwrap();
        let steps: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(steps).unwrap()).unwrap();
        let mut store = EventStore::default();
        let results: Vec<Value> = steps
            .iter()
            .map(|s| {
                let events: Result<Vec<Value>, _> = s["events"].as_array().unwrap().iter().map(|e| schemas().decode("domainEvent", e)).collect();
                let Ok(events) = events else { return json!({ "error": "decode" }) };
                let effects = s["effects"].as_array().unwrap();
                let cancel_types: Vec<&str> = s["cancel"]["effectTypes"].as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
                let commit = CommandCommit {
                    command_id: s["commandId"].as_str().unwrap(),
                    thread_id: s["threadId"].as_str().unwrap(),
                    command_type: s["commandType"].as_str().unwrap(),
                    accepted_at: s["acceptedAt"].as_str().unwrap(),
                    events: &events,
                    effects,
                    cancel_unsettled: s["cancel"].as_object().map(|c| (cancel_types.as_slice(), c["reason"].as_str().unwrap())),
                    now: s["now"].as_str().unwrap(),
                };
                match commit_command(&db, &mut store, &commit) {
                    Ok(c) => {
                        let r = &c.receipt;
                        let receipt = json!({ "commandId": r["commandId"], "threadId": r["aggregateId"], "commandType": r["commandType"], "acceptedAt": r["acceptedAt"], "resultSequence": r["resultSequence"], "status": r["status"], "error": r["error"] });
                        json!({ "receipt": receipt, "sequences": c.stored.iter().map(|(s, _)| s).collect::<Vec<_>>(), "committed": c.committed, "cancelled": c.cancelled_effect_ids.len() })
                    }
                    Err(e) => json!({ "error": format!("{e:?}") }),
                }
            })
            .collect();
        std::fs::write(out, Value::Array(results).to_string()).unwrap();
    }
}
