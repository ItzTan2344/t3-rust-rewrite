//! `orchestration.subscribeShell` (ws.ts subscribeOrchestrationV2Shell, ShellStream.ts) for a
//! fresh subscriber: the active shell snapshot, trimmed as asked, then a live tail of shell
//! deltas. The original learns of new events from an in-memory PubSub; Rust polls
//! `orchestration_events` instead (ADR-026). Resumes (`afterSequence`) stay the original's.

use axum::extract::ws::Message;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// The original batches live events in 50 ms windows (ws.ts toShellStream), so polling at the same
/// pace adds at most one window of delay.
const POLL: Duration = Duration::from_millis(50);
const BATCH: i64 = 512;
// ShellStream.ts NEWEST_SETTLED_KEPT and UNCHANGED_THREAD_SHELL_RESEND_MS.
const NEWEST_SETTLED_KEPT: usize = 25;
const UNCHANGED_RESEND: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Default)]
struct Options {
    marker: bool,
    omit_idle_subagents: bool,
    omit_older_settled: bool,
}

/// The payloads Rust answers: a fresh subscription with only boolean options. Anything else
/// (resumes, bad types, unknown keys) goes to the original, so its decode errors stay its own.
fn options(payload: &Value) -> Option<Options> {
    let mut options = Options::default();
    for (key, value) in payload.as_object()? {
        let value = value.as_bool()?;
        match key.as_str() {
            "requestCompletionMarker" => options.marker = value,
            "omitIdleSubagents" => options.omit_idle_subagents = value,
            "omitOlderSettled" => options.omit_older_settled = value,
            _ => return None,
        }
    }
    Some(options)
}

/// The first chunk of a Rust shell stream, after starting the task that sends the rest, one chunk
/// per client `Ack`. `None`: the original's.
pub(crate) fn subscribe(
    home: &Path,
    request_id: &str,
    payload: &Value,
    acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) -> Option<Value> {
    let options = options(payload)?;
    let (sequence, threads, mut projects, remote) =
        crate::projection::read(home, crate::shell::active_snapshot)?;
    crate::projection::enrich(&mut projects)?;
    let now = chrono::Utc::now().timestamp_millis();
    let (snapshot, subagents) =
        trimmed_snapshot(sequence, threads, projects, &remote, options, now)?;
    let first = chunk(request_id, initial_items(snapshot));
    tokio::spawn(live(
        home.to_path_buf(),
        request_id.to_string(),
        options.marker,
        sequence,
        subagents,
        acks,
        to_client,
    ));
    Some(first)
}

fn chunk(request_id: &str, values: Vec<Value>) -> Value {
    json!({ "_tag": "Chunk", "requestId": request_id, "values": values })
}

/// ShellStream.shellStreamItemsFromInitialSnapshot. Rust resolves every identity before the first
/// snapshot (ADR-026), so every project's root is resolved and no enrichment refresh follows.
fn initial_items(snapshot: Map<String, Value>) -> Vec<Value> {
    let mut roots: Vec<Value> = Vec::new();
    for project in snapshot["projects"].as_array().into_iter().flatten() {
        if !roots.contains(&project["workspaceRoot"]) {
            roots.push(project["workspaceRoot"].clone());
        }
    }
    let mut items = vec![json!({ "kind": "snapshot", "snapshot": snapshot })];
    if !roots.is_empty() {
        let mut marked = snapshot;
        marked.insert("threads".into(), json!([]));
        marked.insert("archivedThreads".into(), json!([]));
        items.push(json!({
            "kind": "snapshot",
            "snapshot": marked,
            "resolvedRepositoryIdentityRoots": roots,
        }));
    }
    items
}

fn lineage<'a>(shell: &'a Value, key: &str) -> &'a Value {
    &shell["lineage"][key]
}

fn is_subagent(shell: &Value) -> bool {
    lineage(shell, "relationshipToParent") == "subagent"
}

/// contracts isListedThreadLineage.
fn is_listed(shell: &Value) -> bool {
    !is_subagent(shell)
        && lineage(shell, "sideChat") != &Value::Bool(true)
        && lineage(shell, "workflowStep") != &Value::Bool(true)
}

fn millis(value: &Value) -> Option<i64> {
    Some(
        chrono::DateTime::parse_from_rfc3339(value.as_str()?)
            .ok()?
            .timestamp_millis(),
    )
}

/// contracts isOlderSettledThreadShell.
fn is_older_settled(shell: &Value, before_ms: i64) -> bool {
    is_listed(shell)
        && shell["delegatedFrom"].is_null()
        && shell["settledOverride"] == "settled"
        && millis(&shell["settledAt"]).is_some_and(|at| at < before_ms)
}

/// contracts isLiveSubagentShell.
fn is_live_subagent(shell: &Value) -> bool {
    !shell["activityRunStatus"].is_null()
        || matches!(
            shell["status"].as_str(),
            Some("queued" | "preparing" | "starting" | "running" | "waiting")
        )
        || !shell["pendingRuntimeRequest"].is_null()
        || shell["pendingBackgroundTasks"]
            .as_array()
            .is_some_and(|tasks| !tasks.is_empty())
}

/// ShellStream.loadSubscriberShellSnapshot after the reads: the snapshot with the subscriber's
/// trims, and the active subagent ids its live filter starts from.
fn trimmed_snapshot(
    sequence: i64,
    threads: Vec<Value>,
    projects: Vec<Value>,
    remote: &HashSet<String>,
    options: Options,
    now_ms: i64,
) -> Option<(Map<String, Value>, HashSet<String>)> {
    let id = |shell: &Value| shell["id"].as_str().unwrap_or_default().to_owned();
    // shellTrimFacts over every active shell.
    let subagents: HashSet<String> = threads.iter().filter(|t| is_subagent(t)).map(id).collect();
    let subagent_parents: HashSet<&str> = threads
        .iter()
        .filter(|t| is_subagent(t))
        .filter_map(|t| lineage(t, "parentThreadId").as_str())
        .collect();
    let mut settled: Vec<i64> = threads
        .iter()
        .filter(|t| is_listed(t) && t["settledOverride"] == "settled")
        .filter_map(|t| millis(&t["settledAt"]))
        .collect();
    settled.sort_unstable_by(|a, b| b.cmp(a));
    let older_before = settled
        .get(NEWEST_SETTLED_KEPT - 1)
        .or(settled.last())
        .copied();

    let mut kept: Vec<&Value> = threads
        .iter()
        .filter(|t| {
            !options.omit_idle_subagents
                || !is_subagent(t)
                || is_live_subagent(t)
                || subagent_parents.contains(t["id"].as_str().unwrap_or_default())
                || remote.contains(t["id"].as_str().unwrap_or_default())
        })
        .collect();
    let mut snapshot = Map::new();
    snapshot.insert("schemaVersion".into(), json!(2));
    snapshot.insert("snapshotSequence".into(), json!(sequence));
    let mut older = None;
    if options.omit_older_settled {
        let before_ms = older_before.unwrap_or(now_ms);
        let mut counts: Vec<(String, i64)> = Vec::new();
        if older_before.is_some() {
            for t in &threads {
                if is_older_settled(t, before_ms) {
                    let project = t["projectId"].as_str()?.to_owned();
                    match counts.iter_mut().find(|(p, _)| *p == project) {
                        Some((_, n)) => *n += 1,
                        None => counts.push((project, 1)),
                    }
                }
            }
        }
        // ShellStream.hiddenChildAncestorIds over the threads the idle trim kept.
        let mut ancestors: HashSet<&str> = HashSet::new();
        for t in kept.iter().filter(|t| !is_listed(t)) {
            ancestors.extend(lineage(t, "parentThreadId").as_str());
            ancestors.extend(lineage(t, "rootThreadId").as_str());
        }
        kept.retain(|t| {
            let id = t["id"].as_str().unwrap_or_default();
            !is_older_settled(t, before_ms)
                || !t["pinnedAt"].is_null()
                || millis(&t["snoozedUntil"]).is_some_and(|until| until > now_ms)
                || is_live_subagent(t)
                || ancestors.contains(id)
                || remote.contains(id)
        });
        let before = chrono::DateTime::from_timestamp_millis(before_ms)?
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        older = Some(json!({
            "before": before,
            "asOfSequence": sequence,
            "counts": counts.into_iter().map(|(project, count)| json!({ "projectId": project, "count": count })).collect::<Vec<_>>(),
        }));
    }
    snapshot.insert("threads".into(), json!(kept));
    snapshot.insert("archivedThreads".into(), json!([]));
    snapshot.insert("projects".into(), json!(projects));
    if let Some(older) = older {
        snapshot.insert("olderSettled".into(), older);
    }
    Some((snapshot, subagents))
}

/// One application event row, as much of it as the shell stream reads.
struct Event {
    sequence: i64,
    project: bool,
    aggregate_id: String,
    event_type: String,
    acknowledges: bool,
}

/// ShellStream.ts ACKNOWLEDGED_THREAD_EVENTS.
const ACKNOWLEDGED: &[&str] = &[
    "thread.settled",
    "thread.unsettled",
    "thread.snoozed",
    "thread.unsnoozed",
    "thread.auto-settle-set",
    "thread.pinned",
    "thread.unpinned",
    "thread.pin-reordered",
    "thread.active-reordered",
    "thread.model-selection-updated",
    "thread.provider-switched",
];

/// The application events after `after` (OrchestrationEventStore.readApplicationRows), each kept
/// or dropped by ShellStream.shouldPublishShellApplicationEvent.
// shortcut: rows of unknown event types are kept (the original's live decode would fail the
// stream); they only cause a shell refetch. Revisit if a newer build's rows reach this reader.
fn read_events(
    db: &rusqlite::Connection,
    after: i64,
    subagents: &mut HashSet<String>,
) -> Option<(i64, Vec<Event>)> {
    let mut statement = db
        .prepare(
            "SELECT sequence, aggregate_kind, stream_id, event_type,
                CASE WHEN event_type = 'thread.created' AND json_valid(payload_json)
                    THEN json_extract(payload_json, '$.lineage.relationshipToParent') END,
                CASE WHEN event_type = 'turn-item.updated' AND json_valid(payload_json)
                    THEN json_extract(payload_json, '$.type') END
             FROM orchestration_events INDEXED BY idx_orchestration_events_application_high_water
             WHERE sequence > ?1
               AND (aggregate_kind = 'project'
                 OR (application_event_version = 2 AND aggregate_kind = 'thread'))
             ORDER BY sequence ASC
             LIMIT ?2",
        )
        .ok()?;
    let mut rows = statement.query(rusqlite::params![after, BATCH]).ok()?;
    let mut last = after;
    let mut events = Vec::new();
    while let Some(row) = rows.next().ok()? {
        let sequence: i64 = row.get(0).ok()?;
        last = sequence;
        let project = row.get::<_, String>(1).ok()? == "project";
        let aggregate_id: String = row.get(2).ok()?;
        let event_type: String = row.get(3).ok()?;
        if !project {
            let relationship: Option<String> = row.get(4).ok()?;
            let item_type: Option<String> = row.get(5).ok()?;
            let keep = match event_type.as_str() {
                "thread.created" => {
                    if relationship.as_deref() == Some("subagent") {
                        subagents.insert(aggregate_id.clone());
                    }
                    true
                }
                "thread.deleted" => true,
                "turn-item.updated"
                    if matches!(
                        item_type.as_deref(),
                        Some("secret_request" | "link_request" | "user_message")
                    ) =>
                {
                    true
                }
                "node.updated"
                | "turn-item.updated"
                | "provider-turn.updated"
                | "message.updated" => !subagents.contains(&aggregate_id),
                _ => true,
            };
            if !keep {
                continue;
            }
        }
        events.push(Event {
            sequence,
            project,
            acknowledges: !project && ACKNOWLEDGED.contains(&event_type.as_str()),
            aggregate_id,
            event_type,
        });
    }
    Some((last, events))
}

/// ShellStream.coalesceShellApplicationEvents: the latest event per aggregate, in sequence order,
/// acknowledging a command when any coalesced event did.
fn coalesce(events: Vec<Event>) -> Vec<Event> {
    let mut latest: HashMap<(bool, String), Event> = HashMap::new();
    for mut event in events {
        let key = (event.project, event.aggregate_id.clone());
        if let Some(previous) = latest.get(&key) {
            event.acknowledges |= previous.acknowledges;
        }
        latest.insert(key, event);
    }
    let mut events: Vec<Event> = latest.into_values().collect();
    events.sort_by_key(|e| e.sequence);
    events
}

/// ws.ts projectShellItems for one coalesced batch: each event with its item and whether it
/// acknowledges a command. `None`: a read Rust cannot answer.
fn shell_items(home: &Path, events: &[Event]) -> Option<Vec<(Value, bool)>> {
    let thread_ids: Vec<String> = events
        .iter()
        .filter(|e| !e.project)
        .map(|e| e.aggregate_id.clone())
        .collect();
    let needs_projects = events
        .iter()
        .any(|e| e.project && e.event_type != "project.deleted");
    let (threads, mut projects) = crate::projection::read(home, |db| {
        let threads = if thread_ids.is_empty() {
            Vec::new()
        } else {
            crate::shell::thread_shells(db, &thread_ids)?
        };
        let projects = if needs_projects {
            crate::project_shell::list_shells(db)?
        } else {
            Vec::new()
        };
        Some((threads, projects))
    })?;
    if needs_projects {
        projects.retain(|p| {
            events
                .iter()
                .any(|e| e.project && p["id"].as_str() == Some(e.aggregate_id.as_str()))
        });
        crate::projection::enrich(&mut projects)?;
    }
    let by_id = |list: &[Value], id: &str| list.iter().find(|v| v["id"] == id).cloned();
    Some(
        events
            .iter()
            .map(|e| {
                let id = e.aggregate_id.as_str();
                let item = if e.project {
                    match by_id(&projects, id).filter(|_| e.event_type != "project.deleted") {
                        Some(project) => json!({ "kind": "project.updated", "sequence": e.sequence, "project": project }),
                        None => json!({ "kind": "project.removed", "sequence": e.sequence, "projectId": id }),
                    }
                } else {
                    match by_id(&threads, id) {
                        Some(shell) if shell["archivedAt"].is_null() => json!({
                            "kind": "thread.updated", "sequence": e.sequence, "location": "active", "thread": shell,
                        }),
                        _ => json!({ "kind": "thread.removed", "sequence": e.sequence, "location": "active", "threadId": id }),
                    }
                };
                (item, e.acknowledges)
            })
            .collect(),
    )
}

/// ShellStream.bufferShellLiveStream's key.
fn buffer_key(item: &Value) -> String {
    let kind = item["kind"].as_str().unwrap_or_default();
    match kind {
        "project.updated" => format!(
            "project:{}",
            item["project"]["id"].as_str().unwrap_or_default()
        ),
        "project.removed" => format!("project:{}", item["projectId"].as_str().unwrap_or_default()),
        "thread.updated" => format!(
            "thread:active:{}",
            item["thread"]["id"].as_str().unwrap_or_default()
        ),
        _ => format!(
            "thread:active:{}",
            item["threadId"].as_str().unwrap_or_default()
        ),
    }
}

/// ShellStream.skipUnchangedThreadShells: drops a thread update equal to the last one sent
/// (ignoring `updatedAt`) within 5 s, unless it acknowledges a command.
#[derive(Default)]
struct SkipUnchanged {
    last_sent: HashMap<String, (Value, Instant)>,
}

impl SkipUnchanged {
    fn keep(&mut self, item: &Value, acknowledges: bool, now: Instant) -> bool {
        match item["kind"].as_str() {
            Some("thread.removed") => {
                self.last_sent
                    .remove(item["threadId"].as_str().unwrap_or_default());
                true
            }
            Some("thread.updated") => {
                let thread = &item["thread"];
                let id = thread["id"].as_str().unwrap_or_default().to_owned();
                if let Some((previous, sent_at)) = self.last_sent.get(&id)
                    && !acknowledges
                    && now.duration_since(*sent_at) < UNCHANGED_RESEND
                {
                    let mut same = thread.clone();
                    same["updatedAt"] = previous["updatedAt"].clone();
                    if &same == previous {
                        return false;
                    }
                }
                self.last_sent.insert(id, (thread.clone(), now));
                true
            }
            _ => true,
        }
    }
}

/// The tail after the first chunk: the completion marker, then live deltas, each chunk sent only
/// after the client acknowledged the one before (ws.ts composeShellStreamWithEnrichment).
async fn live(
    home: PathBuf,
    request_id: String,
    marker: bool,
    mut cursor: i64,
    mut subagents: HashSet<String>,
    mut acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) {
    let mut marker_pending = marker;
    // bufferLatestLiveStream: the newest item per key, delivered in sequence order.
    let mut pending: HashMap<String, Value> = HashMap::new();
    let mut skip = SkipUnchanged::default();
    let mut acked = false;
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
                let home = home.clone();
                let mut known = std::mem::take(&mut subagents);
                let Ok((known, read)) = tokio::task::spawn_blocking(move || {
                    let read = crate::projection::read(&home, |db| read_events(db, cursor, &mut known))
                        .map(|(last, events)| {
                            let events = coalesce(events);
                            // shortcut: a batch Rust cannot read is skipped; the original would end
                            // the stream with an error. Fall back per batch if this shows up.
                            let items = if events.is_empty() { Vec::new() } else { shell_items(&home, &events).unwrap_or_default() };
                            (last, items)
                        });
                    (known, read)
                })
                .await
                else {
                    return;
                };
                subagents = known;
                if let Some((last, items)) = read {
                    cursor = last;
                    let now = Instant::now();
                    for (item, acknowledges) in items {
                        if !skip.keep(&item, acknowledges, now) {
                            continue;
                        }
                        let key = buffer_key(&item);
                        let newer = pending.get(&key).is_none_or(|p| p["sequence"].as_i64() < item["sequence"].as_i64());
                        if newer {
                            pending.insert(key, item);
                        }
                    }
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
            let mut values: Vec<Value> = pending.drain().map(|(_, v)| v).collect();
            values.sort_by_key(|v| v["sequence"].as_i64());
            values
        } else {
            continue;
        };
        acked = false;
        let message = chunk(&request_id, values).to_string();
        if to_client.send(Message::Text(message.into())).is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn thread(id: &str, extra: Value) -> Value {
        let mut t = json!({
            "id": id, "projectId": "p", "status": "idle", "activityRunStatus": null,
            "pendingRuntimeRequest": null, "pendingBackgroundTasks": [], "pinnedAt": null,
            "snoozedUntil": null, "settledOverride": null, "settledAt": null,
            "lineage": { "parentThreadId": null, "relationshipToParent": null, "rootThreadId": id },
        });
        for (k, v) in extra.as_object().unwrap() {
            t[k] = v.clone();
        }
        t
    }

    fn settled(id: &str, minute: u32) -> Value {
        thread(
            id,
            json!({ "settledOverride": "settled", "settledAt": format!("2026-12-08T00:{minute:02}:00.000Z") }),
        )
    }

    const ALL: Options = Options {
        marker: true,
        omit_idle_subagents: true,
        omit_older_settled: true,
    };

    #[test]
    fn options_take_only_fresh_boolean_subscriptions() {
        assert!(options(&json!({ "requestCompletionMarker": true })).is_some());
        assert!(options(&json!({ "afterSequence": 3 })).is_none());
        assert!(options(&json!({ "omitIdleSubagents": "yes" })).is_none());
        assert!(options(&json!(null)).is_none());
    }

    #[test]
    fn keeps_the_newest_25_settled_and_counts_the_rest() {
        let threads: Vec<Value> = (0..30).map(|m| settled(&format!("t{m}"), m)).collect();
        let (snapshot, _) = trimmed_snapshot(7, threads, vec![], &HashSet::new(), ALL, 0).unwrap();
        assert_eq!(snapshot["threads"].as_array().unwrap().len(), 25);
        assert_eq!(
            snapshot["olderSettled"]["before"],
            "2026-12-08T00:05:00.000Z"
        );
        assert_eq!(
            snapshot["olderSettled"]["counts"],
            json!([{ "projectId": "p", "count": 5 }])
        );
        assert_eq!(snapshot["olderSettled"]["asOfSequence"], 7);
    }

    #[test]
    fn with_no_settled_threads_the_cut_is_now_and_counts_are_empty() {
        let (snapshot, _) = trimmed_snapshot(
            0,
            vec![thread("a", json!({}))],
            vec![],
            &HashSet::new(),
            ALL,
            0,
        )
        .unwrap();
        assert_eq!(
            snapshot["olderSettled"]["before"],
            "1970-01-01T00:00:00.000Z"
        );
        assert_eq!(snapshot["olderSettled"]["counts"], json!([]));
        assert_eq!(snapshot["threads"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn idle_subagents_go_unless_live_parent_or_remote() {
        let child = |id: &str, parent: &str, extra: Value| {
            let mut t = thread(id, extra);
            t["lineage"] = json!({ "parentThreadId": parent, "relationshipToParent": "subagent", "rootThreadId": "root" });
            t
        };
        let threads = vec![
            thread("root", json!({})),
            child("idle", "root", json!({})),
            child("live", "root", json!({ "status": "running" })),
            child("parent", "root", json!({})),
            child("grandchild", "parent", json!({})),
            child("remote", "root", json!({})),
        ];
        let remote = HashSet::from(["remote".to_string()]);
        let (snapshot, subagents) = trimmed_snapshot(0, threads, vec![], &remote, ALL, 0).unwrap();
        let ids: Vec<&str> = snapshot["threads"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["root", "live", "parent", "remote"]);
        assert_eq!(subagents.len(), 5);
    }

    #[test]
    fn old_settled_threads_stay_while_pinned_or_above_a_kept_child() {
        let mut threads: Vec<Value> = (30..56).map(|m| settled(&format!("n{m}"), m)).collect();
        let mut pinned = settled("pinned", 1);
        pinned["pinnedAt"] = json!("2026-12-08T00:00:00.000Z");
        let parent = settled("parent", 2);
        let mut side = thread("side", json!({}));
        side["lineage"] = json!({ "parentThreadId": "parent", "relationshipToParent": null, "rootThreadId": "parent", "sideChat": true });
        threads.extend([pinned, parent, settled("gone", 3), side]);
        let (snapshot, _) = trimmed_snapshot(0, threads, vec![], &HashSet::new(), ALL, 0).unwrap();
        let ids: HashSet<&str> = snapshot["threads"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().unwrap())
            .collect();
        assert!(ids.contains("pinned") && ids.contains("parent") && ids.contains("side"));
        assert!(!ids.contains("gone") && !ids.contains("n30"));
        assert_eq!(
            snapshot["olderSettled"]["counts"],
            json!([{ "projectId": "p", "count": 4 }])
        );
    }

    #[test]
    fn without_trims_the_snapshot_has_no_older_settled() {
        let none = Options::default();
        let (snapshot, _) = trimmed_snapshot(
            0,
            (0..30).map(|m| settled(&format!("t{m}"), m)).collect(),
            vec![],
            &HashSet::new(),
            none,
            0,
        )
        .unwrap();
        assert_eq!(snapshot["threads"].as_array().unwrap().len(), 30);
        assert!(!snapshot.contains_key("olderSettled"));
    }

    #[test]
    fn initial_items_mark_every_resolved_root_once() {
        let mut snapshot = Map::new();
        snapshot.insert("threads".into(), json!([thread("a", json!({}))]));
        snapshot.insert("archivedThreads".into(), json!([]));
        snapshot.insert(
            "projects".into(),
            json!([{ "id": "p", "workspaceRoot": "/w" }, { "id": "q", "workspaceRoot": "/w" }]),
        );
        let items = initial_items(snapshot.clone());
        assert_eq!(items.len(), 2);
        assert_eq!(items[1]["resolvedRepositoryIdentityRoots"], json!(["/w"]));
        assert_eq!(items[1]["snapshot"]["threads"], json!([]));
        snapshot.insert("projects".into(), json!([]));
        assert_eq!(initial_items(snapshot).len(), 1);
    }

    #[test]
    fn coalesce_keeps_latest_per_aggregate_and_sticky_acks() {
        let e = |sequence, id: &str, acknowledges| Event {
            sequence,
            project: false,
            aggregate_id: id.into(),
            event_type: "x".into(),
            acknowledges,
        };
        let out = coalesce(vec![e(1, "a", true), e(2, "b", false), e(3, "a", false)]);
        assert_eq!(out.iter().map(|e| e.sequence).collect::<Vec<_>>(), [2, 3]);
        assert!(out[1].acknowledges);
    }

    #[test]
    fn subagent_transcript_events_are_filtered() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE orchestration_events (sequence INTEGER PRIMARY KEY, aggregate_kind TEXT,
               stream_id TEXT, event_type TEXT, payload_json TEXT, application_event_version INT);
             CREATE INDEX idx_orchestration_events_application_high_water ON orchestration_events(sequence);
             INSERT INTO orchestration_events VALUES
               (1, 'thread', 'c', 'thread.created', '{\"lineage\":{\"relationshipToParent\":\"subagent\"}}', 2),
               (2, 'thread', 'c', 'message.updated', '{}', 2),
               (3, 'thread', 'c', 'turn-item.updated', '{\"type\":\"user_message\"}', 2),
               (4, 'thread', 't', 'message.updated', '{}', 2),
               (5, 'thread', 't', 'thread.pinned', '{}', 1),
               (6, 'project', 'p', 'project.deleted', '{}', NULL);",
        )
        .unwrap();
        let mut subagents = HashSet::new();
        let (last, events) = read_events(&db, 0, &mut subagents).unwrap();
        assert_eq!(last, 6);
        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            [1, 3, 4, 6]
        );
        assert!(subagents.contains("c"));
    }

    #[test]
    fn unchanged_shells_are_skipped_for_five_seconds() {
        let mut skip = SkipUnchanged::default();
        let start = Instant::now();
        let item = |updated: &str, title: &str| json!({ "kind": "thread.updated", "thread": { "id": "a", "updatedAt": updated, "title": title } });
        assert!(skip.keep(&item("1", "x"), false, start));
        assert!(!skip.keep(&item("2", "x"), false, start));
        assert!(skip.keep(&item("2", "x"), true, start));
        assert!(skip.keep(&item("3", "y"), false, start));
        assert!(skip.keep(&item("4", "y"), false, start + UNCHANGED_RESEND));
    }
}
