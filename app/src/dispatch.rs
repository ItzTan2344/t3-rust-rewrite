//! `Orchestrator.dispatchCommandWithReceipt` for the thread commands that only rewrite the thread
//! row and need no provider state: unarchive, unsettle, auto-settle, pin, unpin, both reorders,
//! tags, interaction mode and mark-unread (`dispatchThreadMutation`'s checks, `thread_updates` for the change,
//! `commit_command` for the commit). Anything else, an unknown thread, or a configured mode limit is
//! declined (ADR-040, ADR-046). Locks, the publish after commit and the queue follow-ups of other
//! command types wait for the live dispatch loop. Proof: `scripts/check-dispatch.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

use crate::commit_command::{CommandCommit, CommitError, commit_command, commit_rejected_command};
use crate::event_store::{EventStore, ReadFilter, read_events, receipt_get};
use crate::schema::{iso, schemas};
use crate::thread_updates::{Context, plan_thread_update};

#[derive(Debug, PartialEq)]
pub enum DispatchError {
    /// `OrchestratorDispatchError`: the check that refused the command (a rejected receipt stands).
    Refused(String),
    /// `OrchestratorCommandPreviouslyRejectedError`.
    PreviouslyRejected(String),
    /// `OrchestratorCommandIdConflictError`: the receipt belongs to another thread.
    IdConflict { receipt_thread: String },
    /// The original handles this and the port does not: send it there.
    Declined(&'static str),
    Commit(String),
}

#[derive(Debug)]
pub struct Dispatched {
    pub sequence: i64,
    pub stored: Vec<(i64, Value)>,
    pub replayed: bool,
}

pub const FLAG_COMMANDS: [&str; 10] = [
    "thread.unarchive", "thread.unsettle", "thread.auto-settle.set", "thread.pin", "thread.unpin", "thread.pin.reorder",
    "thread.active.reorder", "thread.tag.set", "thread.interaction-mode.set", "thread.mark-unread",
];

fn commit_failure(e: CommitError) -> DispatchError {
    DispatchError::Commit(format!("{e:?}"))
}

/// The refusals of `dispatchThreadMutation` that these commands can hit, in the original's order.
fn refusal(command: &Value, thread: &Value) -> Result<Option<String>, DispatchError> {
    let kind = command["type"].as_str().unwrap_or_default();
    let id = command["threadId"].as_str().unwrap_or_default();
    let set = |key: &str| thread.get(key).is_some_and(|v| !v.is_null());
    if set("deletedAt") {
        return Ok(Some(format!("Thread {id} is deleted.")));
    }
    if kind == "thread.unarchive" && !set("archivedAt") {
        return Ok(Some(format!("Thread {id} is not archived.")));
    }
    let needs_live = ["thread.unsettle", "thread.auto-settle.set", "thread.pin", "thread.unpin", "thread.pin.reorder", "thread.active.reorder"];
    if needs_live.contains(&kind) && set("archivedAt") {
        return Ok(Some(format!("Thread {id} is archived.")));
    }
    if kind == "thread.pin.reorder" && !set("pinnedAt") {
        return Ok(Some(format!("Thread {id} is not pinned and cannot be reordered.")));
    }
    if kind == "thread.active.reorder" && (set("pinnedAt") || thread["settledOverride"] == "settled") {
        return Ok(Some(format!("Thread {id} is not active and cannot be reordered.")));
    }
    Ok(None)
}

/// `replayCommandReceipt`.
fn replay(db: &Connection, command: &Value, receipt: &Value) -> Result<Dispatched, DispatchError> {
    if receipt["status"] == "rejected" {
        return Err(DispatchError::PreviouslyRejected(receipt["error"].as_str().unwrap_or("Previously rejected.").to_owned()));
    }
    if receipt["aggregateId"] != command["threadId"] {
        return Err(DispatchError::IdConflict { receipt_thread: receipt["aggregateId"].as_str().unwrap_or_default().to_owned() });
    }
    let filter = ReadFilter { command: command["commandId"].as_str().map(str::to_owned), only_agent: true, ..Default::default() };
    let stored = read_events(db, &filter).map_err(|e| DispatchError::Commit(e.to_string()))?.into_iter().map(|e| (e["sequence"].as_i64().unwrap_or_default(), e["event"].clone())).collect();
    Ok(Dispatched { sequence: receipt["resultSequence"].as_i64().unwrap_or_default(), stored, replayed: true })
}

/// Dispatches one flag command. `event_id` is the id the allocator hands the event and `now_millis`
/// the clock; both are the caller's so a check can replay what the original did.
pub fn dispatch_thread_flag(db: &Connection, store: &mut EventStore, command: &Value, event_id: &str, now_millis: i64) -> Result<Dispatched, DispatchError> {
    let kind = command["type"].as_str().unwrap_or_default();
    if !FLAG_COMMANDS.contains(&kind) {
        return Err(DispatchError::Declined("command type"));
    }
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    match receipt_get(db, command_id).map_err(|e| DispatchError::Commit(e.to_string()))? {
        Some(receipt) if receipt["aggregateKind"] == "thread" => return replay(db, command, &receipt),
        Some(_) => return Err(DispatchError::Declined("receipt of a project command")),
        None => {}
    }
    let payload: Option<String> = db
        .query_row("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?1", [thread_id], |r| r.get(0))
        .optional()
        .map_err(|e| DispatchError::Commit(e.to_string()))?;
    let Some(thread) = payload.and_then(|p| serde_json::from_str::<Value>(&p).ok()) else {
        return Err(DispatchError::Declined("thread not in the projection"));
    };
    let now = iso(now_millis).ok_or(DispatchError::Declined("clock"))?;
    let refuse = |cause: String| -> Result<Dispatched, DispatchError> {
        let cause = cause.trim().to_owned();
        commit_rejected_command(db, command_id, thread_id, kind, &now, &cause).map_err(commit_failure)?;
        Err(DispatchError::Refused(cause))
    };
    if let Some(cause) = refusal(command, &thread)? {
        return refuse(cause);
    }
    let mut ctx = Context::default();
    if kind == "thread.unsettle"
        && let Some(anchor) = command.get("restoreUnsettledAt")
    {
        ctx.restored_unsettled_at = Some(match anchor.as_str() {
            None => None,
            Some(text) => match iso_of(text) {
                Some(iso) => Some(iso),
                None => return refuse(format!("Thread {thread_id} unsettle anchor {text} is not a valid time.")),
            },
        });
    }
    if kind == "thread.mark-unread" {
        // `getThreadShell(...).latestRunCompletedAt`: the shell's presented run, not the newest run.
        let shells = crate::shell::thread_shells(db, &[thread_id.to_owned()]).ok_or(DispatchError::Declined("thread shell"))?;
        let completed = shells.first().and_then(|s| s["latestRunCompletedAt"].as_str());
        let Some(completed) = completed else {
            return refuse(format!("Thread {thread_id} has no completed run to mark unread."));
        };
        ctx.mark_unread_visited_at = Some(crate::thread_updates::minus_one_millisecond(completed).ok_or(DispatchError::Declined("clock"))?);
    }
    let (event_type, updated) = plan_thread_update(command, &thread, now_millis, &ctx).ok_or(DispatchError::Declined("reducer"))?;
    let event = json!({
        "id": event_id, "type": event_type, "threadId": thread_id, "providerInstanceId": updated["providerInstanceId"],
        "occurredAt": now, "payload": updated,
    });
    let typed = schemas().decode("domainEvent", &event).map_err(|_| DispatchError::Declined("event schema"))?;
    let commit = CommandCommit {
        command_id, thread_id, command_type: kind, accepted_at: &now, events: &[typed], effects: &[], cancel_unsettled: None, now: &now,
    };
    let committed = commit_command(db, store, &commit).map_err(commit_failure)?;
    if committed.receipt["status"] == "rejected" {
        return Err(DispatchError::PreviouslyRejected(committed.receipt["error"].as_str().unwrap_or("Previously rejected.").to_owned()));
    }
    if committed.receipt["aggregateId"] != command["threadId"] {
        return Err(DispatchError::IdConflict { receipt_thread: committed.receipt["aggregateId"].as_str().unwrap_or_default().to_owned() });
    }
    Ok(Dispatched { sequence: committed.receipt["resultSequence"].as_i64().unwrap_or_default(), stored: committed.stored, replayed: !committed.committed })
}

/// `DateTime.make(text)` as an ISO string: the instant the text names, if it names one.
fn iso_of(text: &str) -> Option<String> {
    let millis = codec_rs::schema::date_time_utc::date_parse(text);
    millis.is_finite().then(|| iso(millis as i64)).flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `T3_DISPATCH_STEPS` (`{command, eventId, now}`) on the database copy `T3_DISPATCH_DB`
    /// and writes one result per step to `T3_DISPATCH_OUT`.
    #[test]
    #[ignore = "driven by scripts/check-dispatch.mjs"]
    fn dispatch_steps() {
        let (Ok(db), Ok(steps), Ok(out)) = (std::env::var("T3_DISPATCH_DB"), std::env::var("T3_DISPATCH_STEPS"), std::env::var("T3_DISPATCH_OUT")) else { return };
        let db = Connection::open(db).unwrap();
        let steps: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(steps).unwrap()).unwrap();
        let mut store = EventStore::default();
        let results: Vec<Value> = steps
            .iter()
            .map(|s| match dispatch_thread_flag(&db, &mut store, &s["command"], s["eventId"].as_str().unwrap(), s["now"].as_i64().unwrap()) {
                Ok(d) => json!({ "ok": { "sequence": d.sequence, "events": d.stored.len(), "replayed": d.replayed } }),
                Err(DispatchError::Refused(cause)) => json!({ "err": "OrchestratorDispatchError", "detail": cause }),
                Err(DispatchError::PreviouslyRejected(detail)) => json!({ "err": "OrchestratorCommandPreviouslyRejectedError", "detail": detail }),
                Err(DispatchError::IdConflict { receipt_thread }) => json!({ "err": "OrchestratorCommandIdConflictError", "detail": receipt_thread }),
                Err(e) => json!({ "declined": format!("{e:?}") }),
            })
            .collect();
        std::fs::write(out, Value::Array(results).to_string()).unwrap();
    }
}
