//! `orchestration.subscribeShell` (ws.ts subscribeOrchestrationV2Shell, ShellStream.ts) for a
//! fresh subscriber: the active shell snapshot, trimmed as asked, then a live tail of shell
//! deltas. The original learns of new events from an in-memory PubSub; Rust polls
//! `orchestration_events` instead (ADR-026). Resumes (`afterSequence`) replay the events after the
//! client's cursor when the original would, else answer as it does (`snapshot-required` or a
//! fresh snapshot).

use axum::extract::ws::Message;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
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
// ShellStream.ts SHELL_RESUME_MAX_GAP and SHELL_REPLAY_PAYLOAD_BUDGET_BYTES.
const RESUME_MAX_GAP: i64 = 1_000;
const REPLAY_PAYLOAD_BUDGET: i64 = 8 * 1024 * 1024;

#[derive(Clone, Copy, Default)]
struct Options {
    marker: bool,
    omit_idle_subagents: bool,
    omit_older_settled: bool,
}

#[derive(Default)]
struct Request {
    options: Options,
    after: Option<i64>,
    http_fallback: bool,
    known_identities: Option<String>,
}

/// OrchestrationV2SubscribeShellInput, for the payloads it decodes unchanged. Anything else (bad
/// types, unknown keys) goes to the original, so its decode errors stay its own.
fn request(payload: &Value) -> Option<Request> {
    let mut request = Request::default();
    for (key, value) in payload.as_object()? {
        match key.as_str() {
            "requestCompletionMarker" => request.options.marker = value.as_bool()?,
            "omitIdleSubagents" => request.options.omit_idle_subagents = value.as_bool()?,
            "omitOlderSettled" => request.options.omit_older_settled = value.as_bool()?,
            // NonNegativeInt: a safe integer.
            "afterSequence" => {
                request.after = Some(value.as_u64().filter(|n| *n < 1 << 53)? as i64)
            }
            "httpSnapshotFallback" if value == &Value::Bool(true) => request.http_fallback = true,
            "knownProjectIdentities" => request.known_identities = Some(value.as_str()?.to_owned()),
            _ => return None,
        }
    }
    Some(request)
}

/// The frames to send now (at most the first chunk) after starting the task that sends the rest,
/// one chunk per client `Ack`. `None`: the original's.
pub(crate) fn subscribe(
    home: &Path,
    request_id: &str,
    payload: &Value,
    mut acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) -> Option<Vec<Value>> {
    let request = request(payload)?;
    let Some(after) = request.after else {
        return fresh(home, request_id, request.options, acks, to_client);
    };
    let Some((high, subagents, mut projects, events)) =
        crate::projection::read(home, |db| resume_reads(db, after))?
    else {
        if !request.http_fallback {
            return fresh(home, request_id, request.options, acks, to_client);
        }
        // The stream's only item; it ends once the client acknowledges it.
        let id = request_id.to_string();
        tokio::spawn(async move {
            if acks.recv().await.is_some() {
                let exit = json!({ "_tag": "Exit", "requestId": id, "exit": { "_tag": "Success", "value": null } });
                let _ = to_client.send(Message::Text(exit.to_string().into()));
            }
        });
        return Some(vec![chunk(
            request_id,
            vec![json!({ "kind": "snapshot-required" })],
        )]);
    };
    crate::projection::enrich(&mut projects)?;
    let roots = resume_identity_roots(
        &projects,
        workspace_roots(&projects),
        request.known_identities.as_deref(),
    );
    let mut chunks: VecDeque<Vec<Value>> = VecDeque::new();
    if !roots.is_empty() {
        chunks.push_back(vec![marked_snapshot(high, &projects, roots)]);
    }
    // ws.ts toShellStream over the replayed events: batches of up to 512, each coalesced.
    // shortcut: shells are read now, not as each batch is sent; differs only under concurrent writes.
    let mut skip = SkipUnchanged::default();
    let now = Instant::now();
    for batch in events.chunks(BATCH as usize) {
        let items = shell_items(home, &coalesce(batch.to_vec()))?;
        let kept: Vec<Value> = items
            .into_iter()
            .filter(|(item, acknowledges)| skip.keep(item, *acknowledges, now))
            .map(|(item, _)| item)
            .collect();
        if !kept.is_empty() {
            chunks.push_back(kept);
        }
    }
    let first = chunks.pop_front().map(|values| chunk(request_id, values));
    tokio::spawn(live(
        home.to_path_buf(),
        request_id.to_string(),
        Tail {
            marker: request.options.marker,
            cursor: high,
            subagents,
            replay: chunks,
            skip,
            acked: first.is_none(),
        },
        acks,
        to_client,
    ));
    Some(first.into_iter().collect())
}

/// A subscription from the current snapshot (no cursor, or one the original would not replay).
fn fresh(
    home: &Path,
    request_id: &str,
    options: Options,
    acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) -> Option<Vec<Value>> {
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
        Tail {
            marker: options.marker,
            cursor: sequence,
            subagents,
            replay: VecDeque::new(),
            skip: SkipUnchanged::default(),
            acked: false,
        },
        acks,
        to_client,
    ));
    Some(vec![first])
}

/// The resume's reads in one transaction: `None` when ShellStream.canResumeShellFrom refuses the
/// cursor, else the head, the active subagent ids (as the filter left them after the replayed
/// events), the project shells and the events after the cursor through the head.
#[allow(clippy::type_complexity)]
fn resume_reads(
    db: &rusqlite::Connection,
    after: i64,
) -> Option<Option<(i64, HashSet<String>, Vec<Value>, Vec<Event>)>> {
    let tx = db.unchecked_transaction().ok()?;
    let high: Option<i64> = tx
        .query_row(crate::shell::SEQUENCE_SQL, [], |r| r.get(0))
        .ok()?;
    let high = high.unwrap_or(0);
    if after != high {
        let gap = high - after;
        if !(0..=RESUME_MAX_GAP).contains(&gap) {
            return Some(None);
        }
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
        if after < pruned {
            return Some(None);
        }
        // OrchestrationEventStore.getReplayStats, with its restored-prompt payload size.
        let bytes: i64 = tx
            .query_row(
                "SELECT COALESCE(SUM(octet_length(CASE
                    WHEN e.event_type IN ('subagent.updated', 'turn-item.updated')
                      AND json_type(e.payload_json, '$.promptSequence') = 'integer'
                    THEN json_set(
                      json_remove(e.payload_json, '$.promptSequence'),
                      '$.prompt',
                      (SELECT json_extract(anchor.payload_json, '$.prompt')
                       FROM orchestration_events AS anchor
                       WHERE anchor.sequence = json_extract(e.payload_json, '$.promptSequence')))
                    ELSE e.payload_json
                  END)), 0)
                 FROM orchestration_events AS e INDEXED BY idx_orchestration_events_application_high_water
                 WHERE e.sequence > ?1 AND e.sequence <= ?2
                   AND (e.aggregate_kind = 'project'
                     OR (e.application_event_version = 2 AND e.aggregate_kind = 'thread'))",
                rusqlite::params![after, high],
                |r| r.get(0),
            )
            .ok()?;
        if bytes > REPLAY_PAYLOAD_BUDGET {
            return Some(None);
        }
    }
    // ProjectionStore.listActiveSubagentThreadIds.
    let mut subagents = HashSet::new();
    let mut statement = tx
        .prepare(
            "SELECT thread_id FROM orchestration_v2_projection_threads
             WHERE deleted_at IS NULL AND archived_at IS NULL
               AND json_extract(payload_json, '$.lineage.relationshipToParent') = 'subagent'",
        )
        .ok()?;
    let mut rows = statement.query([]).ok()?;
    while let Some(row) = rows.next().ok()? {
        subagents.insert(row.get::<_, String>(0).ok()?);
    }
    let mut events = Vec::new();
    let mut cursor = after;
    while cursor < high {
        let (last, batch) = read_events(&tx, cursor, high, &mut subagents)?;
        if last == cursor {
            break;
        }
        events.extend(batch);
        cursor = last;
    }
    let projects = crate::project_shell::list_shells(&tx)?;
    Some(Some((high, subagents, projects, events)))
}

/// Each project's workspace root once, in project order: Rust resolves every identity before
/// answering (ADR-026), so every root counts as resolved.
fn workspace_roots(projects: &[Value]) -> Vec<Value> {
    let mut roots: Vec<Value> = Vec::new();
    for project in projects {
        if !roots.contains(&project["workspaceRoot"]) {
            roots.push(project["workspaceRoot"].clone());
        }
    }
    roots
}

/// The snapshot that marks `roots` as resolved: their projects, no threads.
fn marked_snapshot(sequence: i64, projects: &[Value], roots: Vec<Value>) -> Value {
    let projects: Vec<&Value> = projects
        .iter()
        .filter(|p| roots.contains(&p["workspaceRoot"]))
        .collect();
    json!({
        "kind": "snapshot",
        "snapshot": {
            "schemaVersion": 2,
            "snapshotSequence": sequence,
            "projects": projects,
            "threads": [],
            "archivedThreads": [],
        },
        "resolvedRepositoryIdentityRoots": roots,
    })
}

/// ShellStream.projectIdentitiesDigest: sha256 over `JSON.stringify([id, repositoryIdentity])`
/// per project, base64url.
fn project_identities_digest(projects: &[Value]) -> String {
    let mut hash = Sha256::new();
    for project in projects {
        let mut text = String::new();
        js_stringify(
            &json!([project["id"], project["repositoryIdentity"]]),
            &mut text,
        );
        hash.update(text.as_bytes());
    }
    URL_SAFE_NO_PAD.encode(hash.finalize())
}

/// The key order the original builds a repository identity in (RepositoryIdentityResolver
/// buildRepositoryIdentity, with its locator and origin), which is also the schema's.
const IDENTITY_KEY_ORDER: &[&str] = &[
    "canonicalKey",
    "locator",
    "source",
    "remoteName",
    "remoteUrl",
    "webUrl",
    "rootPath",
    "displayName",
    "provider",
    "owner",
    "name",
    "origin",
];

/// JSON.stringify of a repository identity, keys in the original's order.
// shortcut: a key outside IDENTITY_KEY_ORDER goes last, alphabetically; add it there if the
// identity grows one, or digests stop matching and resumes resend their identities.
fn js_stringify(value: &Value, out: &mut String) {
    match value {
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                js_stringify(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let rank = |k: &str| {
                IDENTITY_KEY_ORDER
                    .iter()
                    .position(|o| *o == k)
                    .unwrap_or(usize::MAX)
            };
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by_key(|k| (rank(k), k.as_str()));
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                js_stringify(&map[key], out);
            }
            out.push('}');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// ShellStream.resumeIdentityRoots: a client that names the current identities holds them, but it
/// keeps a cached identity over an absent one, so roots resolved to no identity still go out.
fn resume_identity_roots(projects: &[Value], roots: Vec<Value>, known: Option<&str>) -> Vec<Value> {
    if known != Some(project_identities_digest(projects).as_str()) {
        return roots;
    }
    roots
        .into_iter()
        .filter(|root| {
            projects
                .iter()
                .any(|p| &p["workspaceRoot"] == root && p["repositoryIdentity"].is_null())
        })
        .collect()
}

fn chunk(request_id: &str, values: Vec<Value>) -> Value {
    json!({ "_tag": "Chunk", "requestId": request_id, "values": values })
}

/// ShellStream.shellStreamItemsFromInitialSnapshot. Rust resolves every identity before the first
/// snapshot (ADR-026), so every project's root is resolved and no enrichment refresh follows.
fn initial_items(snapshot: Map<String, Value>) -> Vec<Value> {
    let roots = workspace_roots(
        snapshot["projects"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default(),
    );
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
#[derive(Clone)]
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
    through: i64,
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
             WHERE sequence > ?1 AND sequence <= ?3
               AND (aggregate_kind = 'project'
                 OR (application_event_version = 2 AND aggregate_kind = 'thread'))
             ORDER BY sequence ASC
             LIMIT ?2",
        )
        .ok()?;
    let mut rows = statement
        .query(rusqlite::params![after, BATCH, through])
        .ok()?;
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

/// What follows the first frames: replayed chunks, the completion marker, then live deltas from
/// `cursor`. `acked`: nothing was sent yet, so the next chunk goes without waiting.
struct Tail {
    marker: bool,
    cursor: i64,
    subagents: HashSet<String>,
    replay: VecDeque<Vec<Value>>,
    skip: SkipUnchanged,
    acked: bool,
}

/// The tail after the first chunk, each chunk sent only after the client acknowledged the one
/// before (ws.ts composeShellStreamWithEnrichment).
async fn live(
    home: PathBuf,
    request_id: String,
    tail: Tail,
    mut acks: mpsc::UnboundedReceiver<()>,
    to_client: mpsc::UnboundedSender<Message>,
) {
    let Tail {
        marker: mut marker_pending,
        mut cursor,
        mut subagents,
        mut replay,
        mut skip,
        mut acked,
    } = tail;
    // bufferLatestLiveStream: the newest item per key, delivered in sequence order.
    let mut pending: HashMap<String, Value> = HashMap::new();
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
                    let read = crate::projection::read(&home, |db| read_events(db, cursor, i64::MAX, &mut known))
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
        let values = if let Some(values) = replay.pop_front() {
            values
        } else if marker_pending {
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
    fn request_decodes_only_what_the_schema_keeps() {
        assert!(request(&json!({ "requestCompletionMarker": true })).is_some());
        let resume = request(&json!({ "afterSequence": 3, "httpSnapshotFallback": true, "knownProjectIdentities": "x" })).unwrap();
        assert_eq!(
            (
                resume.after,
                resume.http_fallback,
                resume.known_identities.as_deref()
            ),
            (Some(3), true, Some("x"))
        );
        assert!(request(&json!({ "afterSequence": -1 })).is_none());
        assert!(request(&json!({ "afterSequence": 1.5 })).is_none());
        assert!(request(&json!({ "httpSnapshotFallback": false })).is_none());
        assert!(request(&json!({ "omitIdleSubagents": "yes" })).is_none());
        assert!(request(&json!(null)).is_none());
    }

    #[test]
    fn identities_digest_matches_node() {
        // Computed in Node with ShellStream.projectIdentitiesDigest's code.
        let projects = vec![
            json!({ "id": "p1", "workspaceRoot": "C:/r", "repositoryIdentity": {
                "name": "t3code", "owner": "pingdotgg", "provider": "github", "displayName": "pingdotgg/t3code",
                "rootPath": "C:/r", "canonicalKey": "github.com/pingdotgg/t3code",
                "locator": { "remoteUrl": "https://github.com/pingdotgg/t3code.git", "remoteName": "origin", "source": "git-remote" },
            } }),
            json!({ "id": "p2", "workspaceRoot": "C:/w", "repositoryIdentity": null }),
        ];
        let digest = project_identities_digest(&projects);
        assert_eq!(digest, "d4WzGsSJczqwHuo1-8HQnqz9whPMIWRRqReAOd8vt9Y");
        let roots = workspace_roots(&projects);
        assert_eq!(
            resume_identity_roots(&projects, roots.clone(), Some(&digest)),
            vec![json!("C:/w")]
        );
        assert_eq!(
            resume_identity_roots(&projects, roots.clone(), Some("stale")),
            roots
        );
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
        let (last, events) = read_events(&db, 0, i64::MAX, &mut subagents).unwrap();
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
