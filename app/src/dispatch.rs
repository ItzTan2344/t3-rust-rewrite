//! `Orchestrator.dispatchCommandWithReceipt` for `thread.create` (without an initial message or a
//! native import), `thread.delete` (its cascade, `onlyIfUnused`; a thread that may hold attachments is
//! declined) and the thread flag commands: archive, unarchive, settle,
//! unsettle, auto-settle, pin, unpin, both reorders, tags, interaction mode and mark-unread
//! (`dispatchThreadMutation`'s checks, `thread_updates` for the change, the provider-session detach
//! of archive and settle, archive's queued and preparing run cancellation, settle's cancels of
//! questions answered by message and of automatic queued runs, the pending link request closing,
//! archive and unarchive of the live side chats, the delegated-completion cohort disposal of
//! archive and of a settled wake, `commit_command` for the commit). Anything else, an unknown
//! thread, a configured mode limit, and the archive and settle cases still left to the original
//! (a guest share or guest send, a side chat the original would refuse) are
//! declined (ADR-040, ADR-046). `Dispatcher` adds the caller's mode limit recheck, the per-thread
//! locks and the publish after commit; the queue follow-ups of other command types wait for the live
//! dispatch loop. Proof: `scripts/check-dispatch.mjs`.
#![allow(dead_code)] // no caller until the dispatch loop exists (ADR-046)

use std::collections::HashSet;
use std::sync::{Condvar, Mutex};

use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};

use crate::commit_command::{CommandCommit, CommitError, commit_command, commit_rejected_command};
use crate::orchestration_schema::background_work::{WorkItem, pending_tasks, provider_tasks};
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
    /// `OrchestratorThreadAlreadyExistsError`: create's id is taken, tombstones included (a rejected receipt stands).
    ThreadExists(String),
    /// `OrchestratorThreadAboveModeLimitError`: no receipt, since the caller's modes can change.
    AboveModeLimit { mode: &'static str, runtime_mode: String, interaction_mode: String },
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

pub const FLAG_COMMANDS: [&str; 20] = [
    "thread.archive", "thread.settle", "thread.unarchive", "thread.unsettle", "thread.auto-settle.set", "thread.pin", "thread.unpin", "thread.pin.reorder",
    "thread.active.reorder", "thread.tag.set", "thread.interaction-mode.set", "thread.mark-unread", "thread.runtime-mode.set", "thread.tool-overrides.set",
    "thread.metadata.update", "thread.visit", "thread.issue.link", "thread.issue.unlink", "thread.pull-request.link", "thread.pull-request.unlink",
];

/// A caller's `DispatchModeLimit` (MCP tools). The administrator's ceiling is not ported (ADR-031).
pub struct ModeLimit<'a> {
    pub runtime_mode: &'a str,
    pub interaction_mode: &'a str,
}

/// `exceededDispatchModeLimit`. An unknown mode ranks above every known one.
fn exceeded(limit: &ModeLimit, runtime_mode: &str, interaction_mode: &str) -> Option<&'static str> {
    let runtime = |m: &str| ["approval-required", "auto-accept-edits", "auto", "full-access"].iter().position(|k| *k == m).unwrap_or(usize::MAX);
    let interaction = |m: &str| ["plan", "default"].iter().position(|k| *k == m).unwrap_or(usize::MAX);
    if runtime(runtime_mode) > runtime(limit.runtime_mode) {
        Some("runtime")
    } else if interaction(interaction_mode) > interaction(limit.interaction_mode) {
        Some("interaction")
    } else {
        None
    }
}

/// EventSink's publish lane: the commit and the publish of its stored events happen in one critical
/// section, so subscribers see events in sequence order. It owns the event store's append hints.
pub struct Lane {
    store: Mutex<EventStore>,
    events: tokio::sync::broadcast::Sender<(i64, Value)>,
}

impl Default for Lane {
    fn default() -> Self {
        // shortcut: a bounded channel where the original's PubSub is unbounded; a lagging subscriber
        // gets `Lagged` and must reread from the event log, as the polling streams already do.
        Self { store: Mutex::default(), events: tokio::sync::broadcast::channel(1024).0 }
    }
}

impl Lane {
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<(i64, Value)> {
        self.events.subscribe()
    }
}

/// Not a thread id: thread ids are non-empty trimmed strings.
const DELETION_LOCK: &str = "";

/// `threadDispatch.withLock` around `dispatchCommandWithReceipt`: commands on one thread run one at
/// a time; archive and unarchive also hold their live side chats, parent first.
#[derive(Default)]
pub struct Dispatcher {
    held: Mutex<HashSet<String>>,
    released: Condvar,
    pub lane: Lane,
}

pub struct ThreadGuard<'a> {
    dispatcher: &'a Dispatcher,
    ids: Vec<String>,
}

impl ThreadGuard<'_> {
    /// Waits for the thread, keeping the locks already held (the original nests `withLock`).
    fn add(&mut self, id: &str) {
        if self.ids.iter().any(|held| held == id) {
            return;
        }
        let mut held = self.dispatcher.held.lock().unwrap_or_else(|e| e.into_inner());
        while held.contains(id) {
            held = self.dispatcher.released.wait(held).unwrap_or_else(|e| e.into_inner());
        }
        held.insert(id.to_owned());
        self.ids.push(id.to_owned());
    }
}

impl Drop for ThreadGuard<'_> {
    fn drop(&mut self) {
        let mut held = self.dispatcher.held.lock().unwrap_or_else(|e| e.into_inner());
        for id in &self.ids {
            held.remove(id);
        }
        self.dispatcher.released.notify_all();
    }
}

impl Dispatcher {
    pub fn lock(&self, thread_id: &str) -> ThreadGuard<'_> {
        let mut guard = ThreadGuard { dispatcher: self, ids: Vec::new() };
        guard.add(thread_id);
        guard
    }

    /// `dispatchWithReceipt` for the flag commands. Blocks while another command holds a thread it
    /// needs, so callers on the async runtime run it with `spawn_blocking`.
    pub fn dispatch(
        &self, db: &Connection, command: &Value, limit: Option<&ModeLimit>, event_ids: &[&str], clock: &mut dyn FnMut(usize) -> i64,
    ) -> Result<Dispatched, DispatchError> {
        let thread_id = command["threadId"].as_str().unwrap_or_default();
        let delete = command["type"] == "thread.delete";
        // `withDeletionLock`: one deletion at a time, taken before any thread lock.
        let mut guard = self.lock(if delete { DELETION_LOCK } else { thread_id });
        guard.add(thread_id);
        let cascade = match command["type"].as_str() {
            Some("thread.archive" | "thread.unarchive") => live_side_chat_ids(db, thread_id)?,
            Some("thread.delete") => deletion_cascade_ids(db, thread_id)?,
            _ => Vec::new(),
        };
        for id in cascade {
            guard.add(&id);
        }
        dispatch_thread_command(db, &self.lane, command, limit, event_ids, clock)
    }
}

fn commit_failure(e: CommitError) -> DispatchError {
    DispatchError::Commit(format!("{e:?}"))
}

/// The refusals of `dispatchThreadMutation` that these commands can hit, in the original's order.
fn refusal(db: &Connection, command: &Value, thread: &Value) -> Result<Option<String>, DispatchError> {
    let kind = command["type"].as_str().unwrap_or_default();
    let id = command["threadId"].as_str().unwrap_or_default();
    let set = |key: &str| thread.get(key).is_some_and(|v| !v.is_null());
    if set("deletedAt") {
        return Ok(Some(format!("Thread {id} is deleted.")));
    }
    if kind == "thread.metadata.update" {
        for (key, field, what) in [("expectedWorktreePath", "worktreePath", "worktree"), ("expectedBranch", "branch", "branch")] {
            if command.get(key).is_some_and(|expected| *expected != thread[field]) {
                return Ok(Some(format!("Thread {id} {what} changed before the metadata update could be applied.")));
            }
        }
        if command["expectedEmpty"] == true
            && (exists(db, "SELECT 1 FROM orchestration_v2_projection_messages WHERE thread_id = ?1", id)?
                || exists(db, "SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ?1", id)?)
        {
            return Ok(Some(format!("Thread {id} is no longer empty.")));
        }
    }
    if kind == "thread.archive" && set("archivedAt") {
        return Ok(Some(format!("Thread {id} is already archived.")));
    }
    if kind == "thread.archive" && running_delegated_tasks(db, id)? {
        return Ok(Some(format!("Thread {id} has running delegated tasks. Wait for them or cancel them before archiving.")));
    }
    if kind == "thread.unarchive" && !set("archivedAt") {
        return Ok(Some(format!("Thread {id} is not archived.")));
    }
    let needs_live = ["thread.settle", "thread.unsettle", "thread.auto-settle.set", "thread.pin", "thread.unpin", "thread.pin.reorder", "thread.active.reorder"];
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

/// Dispatches one flag, create or delete command. `event_ids` are the ids the allocator hands the events, in order,
/// and `clock` reads the time in milliseconds where the original does (the command's, each settle
/// request response and queued-run cancel, each side chat's), given the index of the event the
/// reading will stamp next; both are the caller's so a check can replay what the original did.
pub fn dispatch_thread_command(
    db: &Connection, lane: &Lane, command: &Value, limit: Option<&ModeLimit>, event_ids: &[&str], clock: &mut dyn FnMut(usize) -> i64,
) -> Result<Dispatched, DispatchError> {
    let kind = command["type"].as_str().unwrap_or_default();
    if !FLAG_COMMANDS.contains(&kind) && kind != "thread.create" && kind != "thread.delete" {
        return Err(DispatchError::Declined("command type"));
    }
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    match receipt_get(db, command_id).map_err(|e| DispatchError::Commit(e.to_string()))? {
        Some(receipt) if receipt["aggregateKind"] == "thread" => return replay(db, command, &receipt),
        Some(_) => return Err(DispatchError::Declined("receipt of a project command")),
        None => {}
    }
    // Rechecked under the lock: the user may have raised the thread's modes since the caller's preflight.
    // `getThreadShell(...)` modes: the live thread row's; a deleted or missing thread has no shell.
    if let Some(limit) = limit
        && let Some((runtime_mode, interaction_mode)) = db
            .query_row(
                "SELECT runtime_mode, interaction_mode FROM orchestration_v2_projection_threads WHERE thread_id = ?1 AND deleted_at IS NULL",
                [thread_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(sql_failure)?
    {
        let (runtime_mode, interaction_mode) = (runtime_mode.as_str(), interaction_mode.as_str());
        if let Some(mode) = exceeded(limit, runtime_mode, interaction_mode) {
            return Err(DispatchError::AboveModeLimit { mode, runtime_mode: runtime_mode.to_owned(), interaction_mode: interaction_mode.to_owned() });
        }
    }
    let mut ids = event_ids.iter();
    let mut next_id = || ids.next().copied().ok_or(DispatchError::Declined("event ids"));
    let (mut events, mut effects) = (Vec::new(), Vec::new());
    let mut cancel_unsettled = None;
    // liveSideChatIds and the parent's archive time, both read before the parent changes.
    let cascade = kind == "thread.archive" || kind == "thread.unarchive";
    let side_chats = if cascade { live_side_chat_ids(db, thread_id)? } else { Vec::new() };
    let parent_archived_at = stored_thread(db, thread_id)?.and_then(|t| t["archivedAt"].as_str().and_then(millis_of));
    let planned = match kind {
        "thread.create" => plan_create(db, command, &mut events, &mut next_id, clock),
        "thread.delete" => {
            // Checked under the thread lock: a message sent since the client looked keeps the thread.
            if command["onlyIfUnused"] == true
                && (exists(db, "SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ?1", thread_id)?
                    || exists(db, "SELECT 1 FROM orchestration_v2_projection_messages WHERE thread_id = ?1", thread_id)?)
            {
                return receipt_only(db, command, clock);
            }
            cancel_unsettled = Some((DELETE_CANCELS.as_slice(), "Thread deleted."));
            plan_deletions(db, command, &mut events, &mut effects, &mut next_id, clock)
        }
        "thread.visit" => plan_visit(db, command, &mut events, &mut next_id, clock),
        _ => mutate(db, command, &mut events, &mut effects, &mut next_id, clock),
    };
    if let Err(e) = planned {
        let cause = match &e {
            DispatchError::Refused(cause) | DispatchError::ThreadExists(cause) => cause.clone(),
            _ => return Err(e),
        };
        let at = iso(clock(0)).ok_or(DispatchError::Declined("clock"))?;
        commit_rejected_command(db, command_id, thread_id, kind, &at, &cause).map_err(commit_failure)?;
        return Err(e);
    }
    if kind == "thread.visit" && events.is_empty() {
        return receipt_only(db, command, clock);
    }
    // Archive takes the live side chats; unarchive restores those this parent's archive took.
    for side in side_chats {
        let archived_at = stored_thread(db, &side)?.and_then(|t| t["archivedAt"].as_str().and_then(millis_of));
        let follows = match (kind, archived_at, parent_archived_at) {
            ("thread.archive", None, _) => true,
            ("thread.unarchive", Some(side_at), Some(parent_at)) => side_at >= parent_at,
            _ => false,
        };
        // Archive leaves a side chat still waiting on delegated tasks active.
        if !follows || (kind == "thread.archive" && running_delegated_tasks(db, &side)?) {
            continue;
        }
        let mut sub = command.clone();
        sub["commandId"] = json!(format!("{command_id}:side-chat:{side}"));
        sub["threadId"] = json!(side);
        mutate(db, &sub, &mut events, &mut effects, &mut next_id, clock).map_err(|e| match e {
            DispatchError::Refused(_) => DispatchError::Declined("side chat refused"),
            e => e,
        })?;
    }
    // `acceptedAt` is the last event's time.
    let accepted_at = events.last().and_then(|e| e["occurredAt"].as_str()).map(str::to_owned).ok_or(DispatchError::Declined("no events"))?;
    let typed = events.iter().map(|e| schemas().decode("domainEvent", e)).collect::<Result<Vec<_>, _>>().map_err(|_| DispatchError::Declined("event schema"))?;
    let commit = CommandCommit {
        command_id, thread_id, command_type: kind, accepted_at: &accepted_at, events: &typed, effects: &effects, cancel_unsettled, now: &accepted_at,
    };
    let committed = {
        let mut store = lane.store.lock().unwrap_or_else(|e| e.into_inner());
        let committed = commit_command(db, &mut store, &commit).map_err(commit_failure)?;
        if committed.committed {
            for event in &committed.stored {
                // No subscriber is not an error.
                let _ = lane.events.send(event.clone());
            }
        }
        committed
    };
    if committed.receipt["status"] == "rejected" {
        return Err(DispatchError::PreviouslyRejected(committed.receipt["error"].as_str().unwrap_or("Previously rejected.").to_owned()));
    }
    if committed.receipt["aggregateId"] != command["threadId"] {
        return Err(DispatchError::IdConflict { receipt_thread: committed.receipt["aggregateId"].as_str().unwrap_or_default().to_owned() });
    }
    Ok(Dispatched { sequence: committed.receipt["resultSequence"].as_i64().unwrap_or_default(), stored: committed.stored, replayed: !committed.committed })
}

/// Effects a deletion cancels: a continuation would hold off the purge, a late title would bring
/// text back, and a start still opening its session would attach it after the detach.
const DELETE_CANCELS: [&str; 4] = ["provider-runtime.continue", "thread-title.generate", "provider-turn.start", "provider-turn.restart"];

/// A command that commits no events still records its receipt (`dispatchCommandWithReceipt`'s
/// empty plan): a delete with `onlyIfUnused` of a thread in use.
fn receipt_only(db: &Connection, command: &Value, clock: &mut dyn FnMut(usize) -> i64) -> Result<Dispatched, DispatchError> {
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    let sequence = crate::event_store::latest_agent_sequence(db, Some(thread_id)).map_err(sql_failure)?;
    let receipt = json!({
        "commandId": command["commandId"], "aggregateKind": "thread", "aggregateId": thread_id, "commandType": command["type"],
        "acceptedAt": iso(clock(0)).ok_or(DispatchError::Declined("clock"))?, "resultSequence": sequence, "status": "accepted", "error": null,
    });
    if !crate::event_store::receipt_insert_if_absent(db, &receipt).map_err(sql_failure)? {
        // Another dispatch of this id got there first.
        let stored = receipt_get(db, command["commandId"].as_str().unwrap_or_default()).map_err(sql_failure)?.ok_or(DispatchError::Declined("receipt"))?;
        return replay(db, command, &stored);
    }
    Ok(Dispatched { sequence, stored: Vec::new(), replayed: false })
}

/// `dispatchThreadCreate` without an initial message, a native import or the dropped link,
/// delegation and workflow fields (ADR-015), which go to the original.
fn plan_create<'a>(
    db: &Connection, command: &Value, events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>, clock: &mut dyn FnMut(usize) -> i64,
) -> Result<(), DispatchError> {
    if ["initialMessage", "importedNativeThread", "linkOrigin", "delegatedFrom", "workflowRun"].iter().any(|k| command.get(*k).is_some()) {
        return Err(DispatchError::Declined("thread.create field"));
    }
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    // Tombstones reserve their ids too; recreating one would overwrite its history.
    if stored_thread(db, thread_id)?.is_some() {
        return Err(DispatchError::ThreadExists(format!("Thread {thread_id} already exists. Use a new thread id.")));
    }
    let now = iso(clock(events.len())).ok_or(DispatchError::Declined("clock"))?;
    let instance = &command["modelSelection"]["instanceId"];
    let mut thread = json!({
        "createdBy": command["createdBy"], "creationSource": command["creationSource"], "id": thread_id, "projectId": command["projectId"], "title": command["title"],
        "providerInstanceId": instance, "modelSelection": command["modelSelection"], "runtimeMode": command["runtimeMode"], "interactionMode": command["interactionMode"],
        "branch": command["branch"], "worktreePath": command["worktreePath"], "activeProviderThreadId": null, "pullRequests": [],
        "lineage": { "parentThreadId": null, "relationshipToParent": null, "rootThreadId": thread_id },
        "forkedFrom": null, "createdAt": now, "updatedAt": now, "archivedAt": null, "settledOverride": null, "settledAt": null,
        "snoozedUntil": null, "snoozedAt": null, "lastVisitedAt": null, "deletedAt": null,
    });
    if command["titleRenamed"] == true {
        thread["titleRenamed"] = json!(true);
    }
    if let Some(overrides) = command.get("toolOverrides") {
        thread["toolOverrides"] = overrides.clone();
    }
    events.push(json!({ "id": next_id()?, "type": "thread.created", "threadId": thread_id, "providerInstanceId": instance, "occurredAt": now, "payload": thread }));
    Ok(())
}

/// `liveDeletionCascadeIds`: the live side chats, then breadth first the live subagent and side
/// chat threads of the same root under the thread or under one already taken.
fn deletion_cascade_ids(db: &Connection, thread_id: &str) -> Result<Vec<String>, DispatchError> {
    let mut queue = vec![thread_id.to_owned()];
    queue.extend(live_side_chat_ids(db, thread_id)?);
    let mut q = db
        .prepare(
            "SELECT t.thread_id, json_extract(t.payload_json, '$.lineage.parentThreadId') FROM orchestration_v2_projection_threads t
             WHERE CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END = (
                 SELECT json_extract(member.payload_json, '$.lineage.rootThreadId') FROM orchestration_v2_projection_threads member WHERE member.thread_id = ?1)
               AND t.deleted_at IS NULL AND json_extract(t.payload_json, '$.lineage.parentThreadId') IS NOT NULL
               AND (json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent' OR json_extract(t.payload_json, '$.lineage.sideChat') = 1)
             ORDER BY t.thread_id",
        )
        .map_err(sql_failure)?;
    let nested: Vec<(String, String)> = q.query_map([thread_id], |r| Ok((r.get(0)?, r.get(1)?))).map_err(sql_failure)?.collect::<Result<_, _>>().map_err(sql_failure)?;
    let mut index = 0;
    while index < queue.len() {
        for (child, parent) in &nested {
            if *parent == queue[index] && !queue.contains(child) {
                queue.push(child.clone());
            }
        }
        index += 1;
    }
    Ok(queue.split_off(1))
}

/// The thread and its cascade (`<id>:cascade:<thread>`), each planned as `planThreadDeletion`
/// plans it, at one clock reading.
fn plan_deletions<'a>(
    db: &Connection, command: &Value, events: &mut Vec<Value>, effects: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>, clock: &mut dyn FnMut(usize) -> i64,
) -> Result<(), DispatchError> {
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    let now = iso(clock(events.len())).ok_or(DispatchError::Declined("clock"))?;
    let cascade = deletion_cascade_ids(db, thread_id)?;
    plan_deletion(db, command_id, thread_id, &now, events, effects, next_id)?;
    for side in cascade {
        plan_deletion(db, &format!("{command_id}:cascade:{side}"), &side, &now, events, effects, next_id)?;
    }
    Ok(())
}

/// `planThreadDeletion` for one thread.
fn plan_deletion<'a>(
    db: &Connection, command_id: &str, thread_id: &str, now: &str, events: &mut Vec<Value>, effects: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>,
) -> Result<(), DispatchError> {
    let Some(thread) = stored_thread(db, thread_id)? else {
        return Err(DispatchError::Declined("thread not in the projection"));
    };
    if may_hold_attachments(db, thread_id)? {
        return Err(DispatchError::Declined("attachments"));
    }
    let deleted_at = if thread["deletedAt"].is_null() { json!(now) } else { thread["deletedAt"].clone() };
    let payload = with(&thread, &[("deletedAt", deleted_at), ("titleRegeneration", Value::Null), ("updatedAt", json!(now))]);
    events.push(json!({ "id": next_id()?, "type": "thread.deleted", "threadId": thread_id, "providerInstanceId": thread["providerInstanceId"], "occurredAt": now, "payload": payload }));
    let mut runs = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 ORDER BY ordinal ASC", [thread_id])?;
    let active: Vec<Value> = runs.iter().filter(|r| ["preparing", "queued", "starting", "running", "waiting"].iter().any(|s| r["status"] == *s)).cloned().collect();
    let instance = |run_id: &Value| active.iter().find(|r| &r["id"] == run_id).map(|r| r["providerInstanceId"].clone());
    for run in &active {
        let payload = with(run, &[("status", json!("cancelled")), ("queuePosition", Value::Null), ("completedAt", json!(now))]);
        if let Some(stored) = runs.iter_mut().find(|r| r["id"] == run["id"]) {
            *stored = payload.clone();
        }
        events.push(json!({ "id": next_id()?, "type": "run.updated", "threadId": thread_id, "runId": run["id"], "providerInstanceId": run["providerInstanceId"], "occurredAt": now, "payload": payload }));
    }
    for attempt in payloads(db, "SELECT payload_json FROM orchestration_v2_projection_run_attempts WHERE thread_id = ?1 ORDER BY run_id ASC, attempt_ordinal ASC", [thread_id])? {
        let Some(provider) = instance(&attempt["runId"]) else { continue };
        if attempt["status"] != "pending" && attempt["status"] != "running" {
            continue;
        }
        events.push(json!({ "id": next_id()?, "type": "run-attempt.updated", "threadId": thread_id, "runId": attempt["runId"], "nodeId": attempt["rootNodeId"], "providerInstanceId": provider, "occurredAt": now,
            "payload": with(&attempt, &[("status", json!("cancelled")), ("completedAt", json!(now))]) }));
    }
    for node in payloads(db, "SELECT payload_json FROM orchestration_v2_projection_nodes WHERE thread_id = ?1 ORDER BY COALESCE(started_at, ''), node_id ASC", [thread_id])? {
        let Some(provider) = instance(&node["runId"]) else { continue };
        if !["pending", "running", "waiting"].iter().any(|s| node["status"] == *s) {
            continue;
        }
        events.push(json!({ "id": next_id()?, "type": "node.updated", "threadId": thread_id, "runId": node["runId"], "nodeId": node["id"], "providerInstanceId": provider, "occurredAt": now,
            "payload": with(&node, &[("status", json!("cancelled")), ("completedAt", json!(now))]) }));
    }
    for request in payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runtime_requests WHERE thread_id = ?1 AND status = 'pending' ORDER BY created_at ASC, runtime_request_id ASC", [thread_id])? {
        let resolved = [("status", json!("cancelled")), ("responseCapability", json!({ "type": "not_resumable", "reason": "The thread was deleted." })), ("resolvedAt", json!(now))];
        events.push(json!({ "id": next_id()?, "type": "runtime-request.updated", "threadId": thread_id, "nodeId": request["nodeId"], "occurredAt": now, "payload": with(&request, &resolved) }));
    }
    // Cohorts read the runs as cancelled above, so disposing one cannot revive its run.
    let tasks = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_subagents WHERE thread_id = ?1 AND origin = 'app_owned' ORDER BY COALESCE(started_at, ''), subagent_id ASC", [thread_id])?;
    let mut parent_ids: Vec<&Value> = Vec::new();
    for id in runs.iter().filter(|r| r.get("delegatedCompletion").is_some()).map(|r| &r["id"]).chain(tasks.iter().map(|t| &t["runId"]).filter(|id| !id.is_null())) {
        if !parent_ids.contains(&id) {
            parent_ids.push(id);
        }
    }
    for id in parent_ids {
        let Some(parent) = runs.iter().find(|r| r["id"] == *id) else { continue };
        let own: Vec<Value> = tasks.iter().filter(|t| t["runId"] == *id).cloned().collect();
        dispose_cohort(parent, &own, now, events, next_id)?;
    }
    // An errored session can still own a reusable live runtime.
    for session in bound_sessions(db, thread_id)?.into_iter().filter(|s| s["status"] != "stopped") {
        let session_id = &session["id"];
        events.push(json!({
            "id": next_id()?, "type": "provider-session.detached", "threadId": thread_id, "driver": session["driver"], "providerInstanceId": session["providerInstanceId"], "occurredAt": now,
            "payload": { "providerSessionId": session_id, "detachedAt": now, "reason": "Thread deleted." },
        }));
        effects.push(json!({ "id": format!("effect:{command_id}:provider-session.detach:{}", session_id.as_str().unwrap_or_default()), "commandId": command_id, "threadId": thread_id,
            "request": { "type": "provider-session.detach", "providerSessionId": session_id, "detail": "Thread deleted.", "revokeMcpCredential": true } }));
    }
    // The original also queues the dropped scheduled-task and preview cleanups (ADR-015); kept so the outbox matches.
    for kind in ["scheduled-tasks.cleanup", "terminal.cleanup", "preview.cleanup", "thread-content.purge"] {
        effects.push(json!({ "id": format!("effect:{command_id}:{kind}"), "commandId": command_id, "threadId": thread_id, "request": { "type": kind } }));
    }
    Ok(())
}

/// Whether `getThreadAttachmentIds` could return anything: a message, question answer, render or
/// app output of the thread, a deleted fork source it would release, or a guest's pending files.
/// shortcut: such a delete goes to the original instead of porting the attachment walk; port it
/// with the attachment cleanup worker.
fn may_hold_attachments(db: &Connection, thread_id: &str) -> Result<bool, DispatchError> {
    Ok(exists(db, "SELECT 1 FROM orchestration_v2_projection_messages WHERE thread_id = ?1 AND json_array_length(payload_json, '$.attachments') > 0", thread_id)?
        || exists(db, "SELECT 1 FROM orchestration_v2_projection_turn_items WHERE thread_id = ?1 AND ((type = 'dynamic_tool' AND (payload_json LIKE '%htmlRender%' OR payload_json LIKE '%t3McpApp%' OR payload_json LIKE '%preview_recording_stop%'))
             OR (type = 'user_input_request' AND json_type(payload_json, '$.questionAnswer.attachmentsByQuestionId') IS NOT NULL))", thread_id)?
        || exists(db, "WITH RECURSIVE source(thread_id) AS (
               SELECT json_extract(thread.payload_json, '$.forkedFrom.threadId') FROM orchestration_v2_projection_threads AS thread
               WHERE thread.thread_id = ?1 AND json_extract(thread.payload_json, '$.forkedFrom.type') = 'run' AND json_extract(thread.payload_json, '$.lineage.sideChat') IS NOT 1
               UNION
               SELECT json_extract(thread.payload_json, '$.forkedFrom.threadId') FROM orchestration_v2_projection_threads AS thread JOIN source USING (thread_id)
               WHERE thread.deleted_at IS NOT NULL AND json_extract(thread.payload_json, '$.forkedFrom.type') = 'run' AND json_extract(thread.payload_json, '$.lineage.sideChat') IS NOT 1)
             SELECT 1 FROM source JOIN orchestration_v2_projection_threads AS thread USING (thread_id) WHERE thread.deleted_at IS NOT NULL", thread_id)?
        || exists(db, "SELECT 1 FROM orchestration_v2_projection_threads AS thread, json_each(thread.payload_json, '$.guestShare.messages') AS message, json_each(message.value, '$.attachments')
             WHERE thread.thread_id = ?1 AND json_extract(message.value, '$.status') = 'pending'", thread_id)?)
}

/// `dispatchThreadVisit`: read state only, so no thread copy, no `updatedAt` and no transcript read.
/// A visit that neither moves the watermark forward nor opens the thread plans nothing.
fn plan_visit<'a>(
    db: &Connection, command: &Value, events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>, clock: &mut dyn FnMut(usize) -> i64,
) -> Result<(), DispatchError> {
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    let Some(thread) = stored_thread(db, thread_id)? else {
        return Err(DispatchError::Declined("thread not in the projection"));
    };
    if thread.get("deletedAt").is_some_and(|v| !v.is_null()) {
        return Err(DispatchError::Refused(format!("Thread {thread_id} is deleted.")));
    }
    let text = command["visitedAt"].as_str().unwrap_or_default();
    let Some(visited_at) = iso_of(text) else {
        return Err(DispatchError::Refused(format!("Thread {thread_id} visit time {text} is not a valid timestamp.")));
    };
    let last = thread["lastVisitedAt"].as_str();
    let moves_forward = last.is_none_or(|last| millis_of(&visited_at) > millis_of(last));
    let now_millis = clock(events.len());
    // Opens are timed by the server clock so devices with skewed clocks agree.
    let opens = (command["opened"] == true).then(|| {
        let previous = crate::thread_updates::decoded_opens(thread.get("opens"));
        crate::thread_updates::record_thread_open(previous.as_ref(), now_millis as f64, command["searchQuery"].as_str().unwrap_or_default())
    });
    if !moves_forward && opens.is_none() {
        return Ok(());
    }
    let mut payload = json!({ "lastVisitedAt": if moves_forward { json!(visited_at) } else { thread["lastVisitedAt"].clone() } });
    if let Some(opens) = opens {
        payload["opens"] = opens;
    }
    events.push(json!({
        "id": next_id()?, "type": "thread.visit-recorded", "threadId": thread_id, "providerInstanceId": thread["providerInstanceId"],
        "occurredAt": iso(now_millis).ok_or(DispatchError::Declined("clock"))?, "payload": payload,
    }));
    Ok(())
}

/// `dispatchThreadMutation` for one thread: its checks, then its events and effects appended to
/// the command's. A refusal comes back as `Refused` with nothing appended.
fn mutate<'a>(
    db: &Connection, command: &Value, events: &mut Vec<Value>, effects: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>,
    clock: &mut dyn FnMut(usize) -> i64,
) -> Result<(), DispatchError> {
    let kind = command["type"].as_str().unwrap_or_default();
    let command_id = command["commandId"].as_str().unwrap_or_default();
    let thread_id = command["threadId"].as_str().unwrap_or_default();
    let Some(thread) = stored_thread(db, thread_id)? else {
        return Err(DispatchError::Declined("thread not in the projection"));
    };
    let refuse = |cause: String| -> Result<(), DispatchError> { Err(DispatchError::Refused(cause.trim().to_owned())) };
    if let Some(cause) = refusal(db, command, &thread)? {
        return refuse(cause);
    }
    if let Some(reason) = declined_cascade(kind, &thread) {
        return Err(DispatchError::Declined(reason));
    }
    if kind == "thread.metadata.update" {
        // A continuation queues a message (dispatchMessage); recovery and legacy links read runs and links.
        if let Some(field) = ["continuation", "limitRecovery", "linkedPullRequest"].into_iter().find(|f| command.get(*f).is_some()) {
            return Err(DispatchError::Declined(field));
        }
        // shortcut: a new worktree detaches live sessions after a background-work probe of the provider
        // runtime, which Rust does not run yet; port with the providers (cut-over phase 3).
        if command.get("worktreePath").is_some_and(|path| *path != thread["worktreePath"]) && !live_sessions(db, thread_id)?.is_empty() {
            return Err(DispatchError::Declined("session detach"));
        }
    }
    if kind == "thread.pull-request.link" || kind == "thread.pull-request.unlink" {
        // shortcut: pull request identity reads URLs through every host's parser; only GitHub's
        // (and URL-less keys) is ported, and legacy single links read the legacy key rules. Port
        // the rest with the source-control hosts (cut-over phase 4).
        let set = |key: &str| thread.get(key).is_some_and(|v| !v.is_null());
        let other_host = |l: &Value| crate::projection_writer::pull_request_key(l).is_none();
        let links = thread.get("pullRequests").map(|l| l.as_array().ok_or(DispatchError::Declined("pull requests")).map(|a| a.iter().any(other_host))).transpose()?;
        if set("linkedPullRequest") || set("branchPullRequest") || links.unwrap_or(false) || other_host(command) {
            return Err(DispatchError::Declined("pull request host"));
        }
    }
    if kind == "thread.runtime-mode.set" || kind == "thread.tool-overrides.set" {
        let tools_changed = kind == "thread.tool-overrides.set" && !tool_overrides_equal(&command["toolOverrides"], &thread["toolOverrides"]);
        let detaches = |s: &Value| tools_changed || (kind == "thread.runtime-mode.set" && s["capabilities"]["sessions"]["supportsRuntimeModeSwitchInSession"] != true);
        // shortcut: a detach first asks the live provider runtime (sessionHasBackgroundWork), which Rust
        // does not run yet; port the detach with the providers (cut-over phase 3).
        if live_sessions(db, thread_id)?.iter().any(detaches) {
            return Err(DispatchError::Declined("session detach"));
        }
        // threadHasUnfinishedWork: a session's tools are fixed when it opens.
        if tools_changed
            && (exists(db, "SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status NOT IN ('completed', 'failed', 'cancelled', 'interrupted', 'rolled_back')", thread_id)?
                || exists(db, "SELECT 1 FROM orchestration_v2_projection_runtime_requests WHERE thread_id = ?1 AND status = 'pending'", thread_id)?)
        {
            return refuse("Tools can change once the thread's current work finishes.".into());
        }
    }
    // Settle's request responses and queued-run cancels come before the thread's own event.
    if kind == "thread.settle" {
        if let Some(expected) = command.get("expectedLatestRunId").and_then(Value::as_str) {
            let latest: Option<String> = db
                .query_row("SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id = ?1 ORDER BY ordinal DESC, rowid ASC LIMIT 1", [thread_id], |r| r.get(0))
                .optional()
                .map_err(sql_failure)?;
            if latest.as_deref() != Some(expected) {
                return refuse("The thread received another run before settlement.".into());
            }
        }
        let requests = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runtime_requests WHERE thread_id = ?1 AND status = 'pending' ORDER BY created_at ASC, runtime_request_id ASC", [thread_id])?;
        let blocking = requests.iter().any(|r| r["kind"] != "user_input" || r["responseCapability"]["type"] != "message");
        let running = exists(db, "SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status IN ('preparing', 'starting', 'running', 'waiting')", thread_id)?;
        // Queued runs whose message the user did not type are cancelled; a typed one holds settlement.
        let mut automatic = Vec::new();
        let mut typed_queued = false;
        for run in payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status = 'queued' ORDER BY ordinal ASC", [thread_id])? {
            let message = one(db, "SELECT payload_json FROM orchestration_v2_projection_messages WHERE message_id = ?1 AND thread_id = ?2", [run["userMessageId"].as_str().unwrap_or_default(), thread_id])?;
            let has = |key: &str| message.as_ref().is_some_and(|m| m.get(key).is_some());
            let auto = message.as_ref().is_some_and(|m| m["role"] == "user" && (m["createdBy"] != "user" || has("scheduledTaskId") || has("notification") || has("delegatedCompletion")));
            if !auto {
                typed_queued = true;
            } else if message.as_ref().is_some_and(|m| m["context"].get("guest").is_some()) {
                // guestShareAfterCancelledSend: not ported (guest sharing is dropped, ADR-015).
                automatic.push(None);
            } else {
                automatic.push(Some(run));
            }
        }
        if blocking {
            return refuse(format!("Thread {thread_id} is waiting on an approval or question. Answer it before settling."));
        }
        if running {
            return refuse(format!("Thread {thread_id} is still running. Stop it before settling."));
        }
        if typed_queued {
            return refuse(format!("Thread {thread_id} has a queued message. Send it or remove it from the queue before settling."));
        }
        if awaited_session_work(db, thread_id, thread["activeProviderThreadId"].as_str())? {
            return refuse(format!(
                "Thread {thread_id} is still running background agents or commands, and settling would end them. Wait for them to finish, or press Stop, then settle."
            ));
        }
        let Some(automatic) = automatic.into_iter().collect::<Option<Vec<_>>>() else {
            return Err(DispatchError::Declined("guest send"));
        };
        settle_cancellations(db, thread_id, clock, &requests, &automatic, events, next_id)?;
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
    let now_millis = clock(events.len());
    let now = iso(now_millis).ok_or(DispatchError::Declined("clock"))?;
    let (event_type, updated) = plan_thread_update(command, &thread, now_millis, &ctx).ok_or(DispatchError::Declined("reducer"))?;
    events.push(json!({
        "id": next_id()?, "type": event_type, "threadId": thread_id, "providerInstanceId": updated["providerInstanceId"],
        "occurredAt": now, "payload": updated,
    }));
    if kind == "thread.metadata.update" {
        // Queued even while no session is live: it runs after any in-flight turn start publishes one.
        if updated["title"] != thread["title"] {
            let id = format!("effect:{command_id}:provider-session.apply-thread-title");
            effects.push(json!({ "id": id, "commandId": command_id, "threadId": thread_id, "request": { "type": "provider-session.apply-thread-title", "title": updated["title"] } }));
        }
        if command["regenerateTitle"] == true {
            let id = format!("effect:{command_id}:thread-title.generate");
            effects.push(json!({ "id": id, "commandId": command_id, "threadId": thread_id, "request": { "type": "thread-title.generate", "kind": { "type": "regenerate" } } }));
        }
    }
    if kind == "thread.archive" {
        archive_cancellations(db, thread_id, &now, events, next_id)?;
        dispose_all_cohorts(db, thread_id, &now, events, next_id)?;
    }
    if kind == "thread.archive" || kind == "thread.settle" {
        // closePendingLinkRequests
        let items = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE thread_id = ?1 AND type = 'link_request' AND status = 'waiting' ORDER BY ordinal ASC, turn_item_id ASC", [thread_id])?;
        for mut item in items.into_iter().filter(|i| i["linkStatus"] == "pending") {
            let mut event = json!({ "id": next_id()?, "type": "turn-item.updated", "threadId": thread_id, "occurredAt": now });
            for key in ["runId", "nodeId"] {
                if !item[key].is_null() {
                    event[key] = item[key].clone();
                }
            }
            for (key, value) in [("status", json!("cancelled")), ("linkStatus", json!("cancelled")), ("completedAt", json!(now)), ("updatedAt", json!(now))] {
                item[key] = value;
            }
            event["payload"] = item;
            events.push(event);
        }
    }
    if kind == "thread.archive" || kind == "thread.settle" {
        let reason = if kind == "thread.archive" { "Thread archived." } else { "Thread settled." };
        for session in live_sessions(db, thread_id)? {
            let session_id = &session["id"];
            events.push(json!({
                "id": next_id()?, "type": "provider-session.detached", "threadId": thread_id, "driver": session["driver"],
                "providerInstanceId": session["providerInstanceId"], "occurredAt": now,
                "payload": { "providerSessionId": session_id, "detachedAt": now, "reason": reason },
            }));
            let mut request = json!({ "type": "provider-session.detach", "providerSessionId": session_id, "detail": reason });
            if kind == "thread.archive" {
                request["revokeMcpCredential"] = json!(true);
            }
            let id = format!("effect:{command_id}:provider-session.detach:{}", session_id.as_str().unwrap_or_default());
            effects.push(json!({ "id": id, "commandId": command_id, "threadId": thread_id, "request": request }));
        }
    }
    if kind == "thread.archive" {
        let id = format!("effect:{command_id}:terminal.cleanup");
        effects.push(json!({ "id": id, "commandId": command_id, "threadId": thread_id, "request": { "type": "terminal.cleanup" } }));
    }
    Ok(())
}

/// Settle's `backgroundWorkHoldsCompletion(derivePendingBackgroundWork(...))`, read once no run is
/// active: the work detaching the session would end. Delegated tasks run in their own thread.
fn awaited_session_work(db: &Connection, thread_id: &str, active_provider_thread: Option<&str>) -> Result<bool, DispatchError> {
    let latest: Option<String> = db
        .query_row("SELECT status FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status <> 'queued' ORDER BY ordinal DESC LIMIT 1", [thread_id], |r| r.get(0))
        .optional()
        .map_err(sql_failure)?;
    let threads = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_provider_threads
WHERE thread_id = ?1
  OR owner_node_id IN (SELECT node_id FROM orchestration_v2_projection_nodes WHERE thread_id = ?1)
  OR provider_thread_id IN (SELECT provider_thread_id FROM orchestration_v2_projection_subagents WHERE thread_id = ?1 AND provider_thread_id IS NOT NULL)
ORDER BY COALESCE(first_run_ordinal, 0), provider_thread_id ASC", [thread_id])?;
    let mut providers = Vec::new();
    for t in threads.iter().filter(|t| active_provider_thread.is_none_or(|id| t["id"] == id)) {
        let tasks = provider_tasks(t.get("pendingBackgroundTasks")).ok_or(DispatchError::Declined("provider thread"))?;
        providers.push((t["providerInstanceId"].as_str().unwrap_or_default(), tasks));
    }
    let items = payloads(db, "SELECT i.payload_json FROM orchestration_v2_projection_turn_items i
LEFT JOIN orchestration_v2_projection_runs r ON r.run_id = i.run_id
WHERE i.thread_id = ?1 AND i.type IN ('command_execution', 'dynamic_tool', 'subagent') AND i.status IN ('pending', 'running', 'waiting')
  AND (i.run_id IS NULL OR r.status IS NOT 'rolled_back')
ORDER BY i.ordinal ASC, i.turn_item_id ASC", [thread_id])?
    .into_iter()
    .filter(|i| !(i["type"] == "subagent" && i["origin"] == "app_owned"))
    .map(|i| WorkItem::decode(&i.to_string(), None).ok_or(DispatchError::Declined("turn item")))
    .collect::<Result<Vec<_>, _>>()?;
    let tasks = pending_tasks(false, latest.as_deref(), providers.iter().map(|(id, t)| (*id, t.as_slice())), &items, Vec::new());
    // Commands and monitors hold only when awaited: they are as often a dev server as a wait.
    Ok(tasks.as_array().is_some_and(|ts| ts.iter().any(|t| t["awaited"] == true || t["kind"] == "subagent" || t["kind"] == "background_task")))
}

/// `threadToolOverridesEqual`: equal whatever the key order; absent and empty read alike.
fn tool_overrides_equal(left: &Value, right: &Value) -> bool {
    let switches = |v: &Value, key: &str| v.get(key).and_then(Value::as_object).cloned().unwrap_or_default();
    ["mcpServers", "skills"].iter().all(|key| switches(left, key) == switches(right, key))
}

/// The thread's stored payload, deleted or not.
fn stored_thread(db: &Connection, thread_id: &str) -> Result<Option<Value>, DispatchError> {
    one(db, "SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ?1", [thread_id])
}

/// `liveSideChatIds`: forks this thread sent (transfer order) whose target is a live side chat.
fn live_side_chat_ids(db: &Connection, thread_id: &str) -> Result<Vec<String>, DispatchError> {
    let mut q = db
        .prepare(
            "SELECT child.thread_id FROM orchestration_v2_projection_context_transfers transfer
             JOIN orchestration_v2_projection_threads child ON child.thread_id = transfer.target_thread_id
             WHERE transfer.source_thread_id = ?1 AND transfer.type = 'fork'
               AND json_extract(child.payload_json, '$.lineage.sideChat') IS 1 AND child.deleted_at IS NULL
             ORDER BY transfer.rowid ASC",
        )
        .map_err(sql_failure)?;
    let rows = q.query_map([thread_id], |r| r.get::<_, String>(0)).map_err(sql_failure)?;
    rows.collect::<Result<_, _>>().map_err(sql_failure)
}

/// `hasRunningDelegatedTasks`.
fn running_delegated_tasks(db: &Connection, thread_id: &str) -> Result<bool, DispatchError> {
    exists(db, "SELECT 1 FROM orchestration_v2_projection_subagents WHERE thread_id = ?1 AND origin = 'app_owned' AND child_thread_id IS NOT NULL AND status IN ('pending', 'running', 'waiting')", thread_id)
}

fn millis_of(text: &str) -> Option<i64> {
    let millis = codec_rs::schema::date_time_utc::date_parse(text);
    millis.is_finite().then_some(millis as i64)
}

fn sql_failure(e: rusqlite::Error) -> DispatchError {
    DispatchError::Commit(e.to_string())
}

fn exists(db: &Connection, sql: &str, thread_id: &str) -> Result<bool, DispatchError> {
    db.query_row(sql, [thread_id], |_| Ok(())).optional().map(|r| r.is_some()).map_err(sql_failure)
}

/// The archive cases whose extra events (cohort disposal, guest attachment cleanup) are not
/// ported. Settle's are checked where it runs.
fn declined_cascade(kind: &str, thread: &Value) -> Option<&'static str> {
    (kind == "thread.archive" && thread.get("guestShare").is_some_and(|v| !v.is_null())).then_some("guest share")
}

/// The stored payload a query selects, if any.
fn one<P: rusqlite::Params>(db: &Connection, sql: &str, params: P) -> Result<Option<Value>, DispatchError> {
    let row: Option<String> = db.query_row(sql, params, |r| r.get(0)).optional().map_err(sql_failure)?;
    row.map(|p| serde_json::from_str(&p).map_err(|_| DispatchError::Declined("stored payload"))).transpose()
}

/// A copy of a stored payload with some fields replaced.
fn with(payload: &Value, fields: &[(&str, Value)]) -> Value {
    let mut copy = payload.clone();
    for (key, value) in fields {
        copy[*key] = value.clone();
    }
    copy
}

/// Settle's cascade: each pending question answered by message is cancelled as
/// `dispatchRuntimeRequestRespond` cancels one (no session, so no effect), then each automatic
/// queued run as `queuedRunCancellationEvents` cancels it.
fn settle_cancellations<'a>(db: &Connection, thread_id: &str, clock: &mut dyn FnMut(usize) -> i64, requests: &[Value], automatic: &[Value], events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>) -> Result<(), DispatchError> {
    let set_if = |event: &mut Value, key: &str, value: &Value| {
        if !value.is_null() {
            event[key] = value.clone();
        }
    };
    for request in requests {
        let now = &iso(clock(events.len())).ok_or(DispatchError::Declined("clock"))?;
        let node_id = request["nodeId"].as_str().unwrap_or_default();
        let node = one(db, "SELECT payload_json FROM orchestration_v2_projection_nodes WHERE thread_id = ?1 AND node_id = ?2", [thread_id, node_id])?;
        let item = one(
            db,
            "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE thread_id = ?1 AND node_id = ?2 AND type IN ('approval_request', 'user_input_request') AND json_extract(payload_json, '$.requestId') = ?3 ORDER BY ordinal ASC LIMIT 1",
            [thread_id, node_id, request["id"].as_str().unwrap_or_default()],
        )?;
        let node_run = node.as_ref().map(|n| n["runId"].clone()).unwrap_or(Value::Null);
        let mut event = json!({ "id": next_id()?, "type": "runtime-request.updated", "threadId": thread_id, "nodeId": node_id, "occurredAt": now,
            "payload": with(request, &[("status", json!("resolved")), ("resolvedAt", json!(now)), ("decision", json!("cancel"))]) });
        set_if(&mut event, "runId", &node_run);
        events.push(event);
        if let Some(node) = node {
            let mut event = json!({ "id": next_id()?, "type": "node.updated", "threadId": thread_id, "nodeId": node["id"], "occurredAt": now,
                "payload": with(&node, &[("status", json!("cancelled")), ("completedAt", json!(now))]) });
            set_if(&mut event, "runId", &node_run);
            events.push(event);
        }
        if let Some(item) = item {
            let mut event = json!({ "id": next_id()?, "type": "turn-item.updated", "threadId": thread_id, "occurredAt": now,
                "payload": with(&item, &[("status", json!("cancelled")), ("completedAt", json!(now)), ("updatedAt", json!(now))]) });
            set_if(&mut event, "runId", &item["runId"]);
            set_if(&mut event, "nodeId", &item["nodeId"]);
            events.push(event);
        }
    }
    for run in automatic {
        let now = &iso(clock(events.len())).ok_or(DispatchError::Declined("clock"))?;
        // dispatchQueuedRunCancel reads the run's own user message; a wake disposes its cohort.
        let message = one(db, "SELECT payload_json FROM orchestration_v2_projection_messages WHERE thread_id = ?1 AND run_id = ?2 AND role = 'user' AND message_id = ?3", [thread_id, run["id"].as_str().unwrap_or_default(), run["userMessageId"].as_str().unwrap_or_default()])?;
        if let Some(parent_run_id) = message.as_ref().and_then(|m| m["delegatedCompletion"]["parentRunId"].as_str()) {
            let parent = one(db, "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND run_id = ?2", [thread_id, parent_run_id])?;
            let tasks = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_subagents WHERE thread_id = ?1 AND origin = 'app_owned' AND run_id = ?2 ORDER BY COALESCE(started_at, ''), subagent_id ASC", [thread_id, parent_run_id])?;
            if let Some(parent) = parent {
                dispose_cohort(&parent, &tasks, now, events, next_id)?;
            }
        }
        let root = match run["rootNodeId"].as_str() {
            Some(id) => one(db, "SELECT payload_json FROM orchestration_v2_projection_nodes WHERE thread_id = ?1 AND node_id = ?2", [thread_id, id])?,
            None => None,
        };
        let attempt = match run["activeAttemptId"].as_str() {
            Some(id) => one(db, "SELECT payload_json FROM orchestration_v2_projection_run_attempts WHERE thread_id = ?1 AND attempt_id = ?2", [thread_id, id])?,
            None => None,
        };
        let base = json!({ "threadId": run["threadId"], "runId": run["id"], "providerInstanceId": run["providerInstanceId"], "occurredAt": now });
        let mut event = with(&base, &[("id", json!(next_id()?)), ("type", json!("run.updated")), ("payload", with(run, &[("status", json!("cancelled")), ("queuePosition", Value::Null), ("completedAt", json!(now))]))]);
        set_if(&mut event, "nodeId", &run["rootNodeId"]);
        events.push(event);
        if let (Some(attempt), Some(root)) = (&attempt, &root) {
            events.push(with(&base, &[("id", json!(next_id()?)), ("type", json!("run-attempt.updated")), ("nodeId", root["id"].clone()), ("payload", with(attempt, &[("status", json!("cancelled")), ("completedAt", json!(now))]))]));
        }
        if let Some(root) = &root {
            events.push(with(&base, &[("id", json!(next_id()?)), ("type", json!("node.updated")), ("nodeId", root["id"].clone()), ("payload", with(root, &[("status", json!("cancelled")), ("completedAt", json!(now))]))]));
        }
    }
    Ok(())
}

/// `disposeAllDelegatedCompletionCohorts` as archive calls it (no queued delivery cancelled): each
/// cohort's parent run, from runs that carry a cohort (ordinal order) then the runs of app-owned
/// tasks the command reads (unsettled ones, start order), as the command's earlier events left it.
fn dispose_all_cohorts<'a>(db: &Connection, thread_id: &str, now: &str, events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>) -> Result<(), DispatchError> {
    let runs = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 ORDER BY ordinal ASC", [thread_id])?;
    // readCommandProjection's omitSettledSubagents: a finished task whose result went somewhere, with no active run.
    let tasks = payloads(
        db,
        "SELECT payload_json FROM orchestration_v2_projection_subagents AS task WHERE thread_id = ?1 AND origin = 'app_owned' AND run_id IS NOT NULL
           AND NOT (task.status IN ('completed', 'failed', 'cancelled', 'interrupted')
             AND COALESCE(task.completion_delivery_state, '') IN ('acknowledged', 'delivered', 'disposed')
             AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_runs AS run WHERE run.run_id = task.run_id AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')))
         ORDER BY COALESCE(started_at, ''), subagent_id ASC", [thread_id])?;
    let mut parent_ids: Vec<&Value> = Vec::new();
    for id in runs.iter().filter(|r| r.get("delegatedCompletion").is_some()).map(|r| &r["id"]).chain(tasks.iter().map(|t| &t["runId"])) {
        if !parent_ids.contains(&id) {
            parent_ids.push(id);
        }
    }
    for id in parent_ids {
        // getProjectionWithPendingEvents: a run this command already changed is read as changed.
        let pending = events.iter().rev().find(|e| e["type"] == "run.updated" && e["threadId"] == thread_id && e["runId"] == *id).map(|e| e["payload"].clone());
        let Some(parent) = pending.or_else(|| runs.iter().find(|r| r["id"] == *id).cloned()) else { continue };
        let own: Vec<Value> = tasks.iter().filter(|t| t["runId"] == *id).cloned().collect();
        dispose_cohort(&parent, &own, now, events, next_id)?;
    }
    Ok(())
}

/// `disposeDelegatedCompletionCohort` with the disposition `disposed`, no wake's task ids and no
/// queued delivery cancelled, the only way archive and settle call it: the cohort closes and each
/// task whose result is still owed is marked disposed.
fn dispose_cohort<'a>(parent: &Value, tasks: &[Value], now: &str, events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>) -> Result<(), DispatchError> {
    let cohort = parent.get("delegatedCompletion");
    if cohort.is_none() && tasks.is_empty() {
        return Ok(());
    }
    let next_generation = cohort.and_then(|c| c.get("nextGeneration")).cloned().unwrap_or(json!(1));
    let closed = json!({ "disposition": "disposed", "nextGeneration": next_generation, "delivery": null });
    let mut event = json!({ "id": next_id()?, "type": "run.updated", "threadId": parent["threadId"], "runId": parent["id"], "providerInstanceId": parent["providerInstanceId"], "occurredAt": now,
        "payload": with(parent, &[("delegatedCompletion", closed)]) });
    if !parent["rootNodeId"].is_null() {
        event["nodeId"] = parent["rootNodeId"].clone();
    }
    events.push(event);
    for task in tasks {
        if ["acknowledged", "delivered", "disposed"].iter().any(|s| task["completionDelivery"]["state"] == *s) {
            continue;
        }
        let mut event = json!({ "id": next_id()?, "type": "subagent.updated", "threadId": parent["threadId"], "nodeId": task["id"], "driver": task["driver"], "providerInstanceId": task["providerInstanceId"], "occurredAt": now,
            "payload": with(task, &[("completionDelivery", json!({ "state": "disposed", "observedByRunId": null })), ("updatedAt", json!(now))]) });
        if !task["runId"].is_null() {
            event["runId"] = task["runId"].clone();
        }
        events.push(event);
    }
    Ok(())
}

/// The stored payloads a query selects, in its order.
fn payloads<P: rusqlite::Params>(db: &Connection, sql: &str, params: P) -> Result<Vec<Value>, DispatchError> {
    let mut q = db.prepare(sql).map_err(sql_failure)?;
    let rows = q.query_map(params, |r| r.get::<_, String>(0)).map_err(sql_failure)?;
    rows.map(|row| serde_json::from_str(&row.map_err(sql_failure)?).map_err(|_| DispatchError::Declined("stored payload"))).collect()
}

/// Archive's cancellation of queued and preparing runs: the runs, the running workspace
/// preparation item of a preparing run, then the open attempts and nodes of those runs.
fn archive_cancellations<'a>(db: &Connection, thread_id: &str, now: &str, events: &mut Vec<Value>, next_id: &mut impl FnMut() -> Result<&'a str, DispatchError>) -> Result<(), DispatchError> {
    let runs = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status IN ('queued', 'preparing') ORDER BY ordinal ASC", [thread_id])?;
    if runs.is_empty() {
        return Ok(());
    }
    let instance = |run_id: &Value| runs.iter().find(|r| &r["id"] == run_id).map(|r| r["providerInstanceId"].clone()).unwrap_or(Value::Null);
    for run in &runs {
        let mut payload = run.clone();
        for (key, value) in [("status", json!("cancelled")), ("queuePosition", Value::Null), ("completedAt", json!(now))] {
            payload[key] = value;
        }
        events.push(json!({ "id": next_id()?, "type": "run.updated", "threadId": thread_id, "runId": run["id"], "providerInstanceId": run["providerInstanceId"], "occurredAt": now, "payload": payload }));
    }
    let items = payloads(db, "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE thread_id = ?1 AND type = 'command_execution' AND run_id IN (SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status = 'preparing') ORDER BY ordinal ASC, turn_item_id ASC", [thread_id])?;
    for run in runs.iter().filter(|r| r["status"] == "preparing") {
        let Some(item) = items.iter().find(|i| i["runId"] == run["id"] && i["input"] == "Preparing workspace" && i["status"] == "running") else { continue };
        let mut payload = item.clone();
        for (key, value) in [("status", json!("cancelled")), ("title", json!("Workspace preparation cancelled")), ("completedAt", json!(now)), ("updatedAt", json!(now))] {
            payload[key] = value;
        }
        let mut event = json!({ "id": next_id()?, "type": "turn-item.updated", "threadId": thread_id, "runId": run["id"], "providerInstanceId": run["providerInstanceId"], "occurredAt": now, "payload": payload });
        if !item["nodeId"].is_null() {
            event["nodeId"] = item["nodeId"].clone();
        }
        events.push(event);
    }
    let active = "(SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id = ?1 AND status IN ('queued', 'preparing'))";
    let attempts = payloads(db, &format!("SELECT payload_json FROM orchestration_v2_projection_run_attempts WHERE thread_id = ?1 AND run_id IN {active} AND status IN ('pending', 'running') ORDER BY run_id ASC, attempt_ordinal ASC"), [thread_id])?;
    for attempt in attempts {
        let mut payload = attempt.clone();
        payload["status"] = json!("cancelled");
        payload["completedAt"] = json!(now);
        events.push(json!({ "id": next_id()?, "type": "run-attempt.updated", "threadId": thread_id, "runId": attempt["runId"], "nodeId": attempt["rootNodeId"], "providerInstanceId": instance(&attempt["runId"]), "occurredAt": now, "payload": payload }));
    }
    let nodes = payloads(db, &format!("SELECT payload_json FROM orchestration_v2_projection_nodes WHERE thread_id = ?1 AND run_id IN {active} AND status IN ('pending', 'running', 'waiting') ORDER BY COALESCE(started_at, ''), node_id ASC"), [thread_id])?;
    for node in nodes {
        let mut payload = node.clone();
        payload["status"] = json!("cancelled");
        payload["completedAt"] = json!(now);
        events.push(json!({ "id": next_id()?, "type": "node.updated", "threadId": thread_id, "runId": node["runId"], "nodeId": node["id"], "providerInstanceId": instance(&node["runId"]), "occurredAt": now, "payload": payload }));
    }
    Ok(())
}

/// `getThreadProviderContext(...).providerSessions` that are neither stopped nor failed.
fn live_sessions(db: &Connection, thread_id: &str) -> Result<Vec<Value>, DispatchError> {
    Ok(bound_sessions(db, thread_id)?.into_iter().filter(|s| s["status"] != "stopped" && s["status"] != "error").collect())
}

/// The sessions bound to the thread, in `updated_at`, id order.
fn bound_sessions(db: &Connection, thread_id: &str) -> Result<Vec<Value>, DispatchError> {
    let mut q = db
        .prepare(
            "SELECT session.payload_json FROM orchestration_v2_projection_provider_sessions AS session
             JOIN orchestration_v2_projection_provider_session_bindings AS binding ON binding.provider_session_id = session.provider_session_id
             WHERE binding.thread_id = ?1 ORDER BY session.updated_at ASC, session.provider_session_id ASC",
        )
        .map_err(sql_failure)?;
    let rows = q.query_map([thread_id], |r| r.get::<_, String>(0)).map_err(sql_failure)?;
    let mut live = Vec::new();
    for row in rows {
        live.push(serde_json::from_str(&row.map_err(sql_failure)?).map_err(|_| DispatchError::Declined("provider session"))?);
    }
    Ok(live)
}

/// `DateTime.make(text)` as an ISO string: the instant the text names, if it names one.
fn iso_of(text: &str) -> Option<String> {
    let millis = codec_rs::schema::date_time_utc::date_parse(text);
    millis.is_finite().then(|| iso(millis as i64)).flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `T3_DISPATCH_STEPS` (`{command, limit?, eventIds, eventTimes, receiptTime}`) through a
    /// `Dispatcher` on the database copy `T3_DISPATCH_DB` and writes one result per step to
    /// `T3_DISPATCH_OUT`. Each commit must publish exactly its stored events.
    #[test]
    #[ignore = "driven by scripts/check-dispatch.mjs"]
    fn dispatch_steps() {
        let (Ok(db), Ok(steps), Ok(out)) = (std::env::var("T3_DISPATCH_DB"), std::env::var("T3_DISPATCH_STEPS"), std::env::var("T3_DISPATCH_OUT")) else { return };
        let db = Connection::open(db).unwrap();
        let steps: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(steps).unwrap()).unwrap();
        let dispatcher = Dispatcher::default();
        let mut published = dispatcher.lane.subscribe();
        let results: Vec<Value> = steps
            .iter()
            .map(|s| {
                // The time of the original's event at that index, or its receipt's when it has none.
                let times: Vec<i64> = s["eventTimes"].as_array().unwrap().iter().filter_map(Value::as_i64).collect();
                let fallback = s["receiptTime"].as_i64().unwrap();
                let mut clock = |index: usize| times.get(index).copied().unwrap_or(fallback);
                let ids: Vec<&str> = s["eventIds"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
                let limit = s["limit"].as_object().map(|l| ModeLimit { runtime_mode: l["runtimeMode"].as_str().unwrap(), interaction_mode: l["interactionMode"].as_str().unwrap() });
                let result = dispatcher.dispatch(&db, &s["command"], limit.as_ref(), &ids, &mut clock);
                let sent: Vec<_> = std::iter::from_fn(|| published.try_recv().ok()).collect();
                let expected = match &result {
                    Ok(d) if !d.replayed => d.stored.clone(),
                    _ => Vec::new(),
                };
                assert_eq!(sent, expected, "published events of {}", s["command"]);
                match result {
                    Ok(d) => json!({ "ok": { "sequence": d.sequence, "events": d.stored.len(), "replayed": d.replayed } }),
                    Err(DispatchError::Refused(cause)) => json!({ "err": "OrchestratorDispatchError", "detail": cause }),
                    Err(DispatchError::PreviouslyRejected(detail)) => json!({ "err": "OrchestratorCommandPreviouslyRejectedError", "detail": detail }),
                    Err(DispatchError::IdConflict { receipt_thread }) => json!({ "err": "OrchestratorCommandIdConflictError", "detail": receipt_thread }),
                    Err(DispatchError::ThreadExists(message)) => json!({ "err": "OrchestratorThreadAlreadyExistsError", "detail": message }),
                    Err(DispatchError::AboveModeLimit { mode, runtime_mode, interaction_mode }) => {
                        json!({ "err": "OrchestratorThreadAboveModeLimitError", "detail": format!("{mode} {runtime_mode}/{interaction_mode}") })
                    }
                    Err(e) => json!({ "declined": format!("{e:?}") }),
                }
            })
            .collect();
        std::fs::write(out, Value::Array(results).to_string()).unwrap();
    }

    /// One thread's commands wait for each other; other threads do not wait, and a guard that holds
    /// a parent and its side chat releases both.
    #[test]
    fn thread_locks() {
        use std::sync::mpsc;
        use std::time::Duration;
        let dispatcher = std::sync::Arc::new(Dispatcher::default());
        let mut parent = dispatcher.lock("t-parent");
        parent.add("sc-1");
        let _other = dispatcher.lock("t-other");
        let (tx, rx) = mpsc::channel();
        let waiter = {
            let (dispatcher, tx) = (dispatcher.clone(), tx.clone());
            std::thread::spawn(move || {
                let _side = dispatcher.lock("sc-1");
                tx.send("sc-1").unwrap();
            })
        };
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err(), "the side chat is held by the parent's archive");
        drop(parent);
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)), Ok("sc-1"));
        waiter.join().unwrap();
        let _again = dispatcher.lock("t-parent");
    }
}
