//! `ProjectionMaintenance` in Rust (ADR-045), the parts event-log pruning depends on: the
//! `thread-projections` marker (`EventSink.recordProjectedSequence`) and the deleted-thread purge
//! (`purgeThreads`, `purgeDeletedThread`). Nothing runs behind the front door yet (ADR-040);
//! `scripts/check-maintenance.mjs` runs the original and this on copies of one seeded database.

use rusqlite::{Connection, params};

const PROJECTION_SCHEMA_VERSION: i64 = 2;
const PURGE_BATCH_SIZE: usize = 50;
pub const DELETED_THREAD_TITLE: &str = "Deleted thread";

/// Every thread_id table that holds conversation text (the original's `DELETED_THREAD_CONTENT_TABLES`).
const CONTENT_TABLES: [&str; 11] = [
    "orchestration_v2_turn_item_positions",
    "orchestration_v2_projection_turn_items",
    "orchestration_v2_projection_messages",
    "orchestration_v2_projection_nodes",
    "orchestration_v2_projection_runs",
    "orchestration_v2_projection_subagents",
    "orchestration_v2_projection_context_handoffs",
    "orchestration_v2_projection_runtime_requests",
    "orchestration_v2_projection_plans",
    "mcp_app_model_context",
    "projection_thread_messages",
];

/// `writeMetadata` / `recordProjectedSequence`: one row per projection, upserted. `now` is an ISO
/// timestamp as `DateTime.formatIso` writes it.
pub fn write_metadata(db: &Connection, name: &str, sequence: i64, now: &str) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at) \
         VALUES (?1, ?2, ?3, ?4) ON CONFLICT(projection_name) DO UPDATE SET \
         last_sequence = excluded.last_sequence, updated_at = excluded.updated_at",
        params![name, PROJECTION_SCHEMA_VERSION, sequence, now],
    )?;
    Ok(())
}

/// Records the newest event sequence the projections cover (the `thread-projections` marker).
/// The original also rewrites `schema_version` here; maintenance's own marks leave it alone.
pub fn record_projected_sequence(db: &Connection, sequence: i64, now: &str) -> rusqlite::Result<()> {
    db.execute(
        "INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at) \
         VALUES ('thread-projections', ?1, ?2, ?3) ON CONFLICT(projection_name) DO UPDATE SET \
         schema_version = excluded.schema_version, last_sequence = excluded.last_sequence, \
         updated_at = excluded.updated_at",
        params![PROJECTION_SCHEMA_VERSION, sequence, now],
    )?;
    Ok(())
}

/// `purgeableThreads`: deleted threads no live thread, pending merge-back or open task still reads.
/// With `deleted` given it is that thread's purge (and the deleted fork sources it alone kept);
/// without, the sweep, which only takes threads with something left to remove.
fn purgeable_threads(db: &Connection, deleted: Option<&str>) -> rusqlite::Result<Vec<String>> {
    let candidate = match deleted {
        None => "SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NOT NULL".to_owned(),
        Some(_) => "SELECT ?1 \
             UNION \
             SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId') \
             FROM candidate \
             JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = candidate.thread_id \
             WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'"
            .to_owned(),
    };
    let leftovers = if deleted.is_some() {
        "1 = 1".to_owned()
    } else {
        let tables: String = CONTENT_TABLES
            .iter()
            .map(|t| format!(" OR EXISTS (SELECT 1 FROM {t} WHERE thread_id = thread.thread_id)"))
            .collect();
        format!(
            "(thread.title <> ?2 \
             OR EXISTS ( \
               SELECT 1 FROM orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence \
               WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = thread.thread_id \
                 AND event_type IN ('thread.created', 'thread.deleted') \
                 AND json_extract(payload_json, '$.title') IS NOT ?2) \
             OR json_type(thread.payload_json, '$.guestShare') IS NOT NULL \
             OR EXISTS ( \
               SELECT 1 FROM orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence \
               WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = thread.thread_id \
                 AND event_type NOT IN ('thread.created', 'thread.deleted') \
                 AND NOT (event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running')) \
             OR EXISTS ( \
               SELECT 1 FROM orchestration_v2_effect_outbox AS effect \
               WHERE effect.thread_id = thread.thread_id AND effect.effect_type <> 'thread-content.purge' \
                 AND (effect.status IN ('succeeded', 'cancelled') \
                   OR (effect.status = 'failed' AND effect.last_error IS NOT NULL))) \
             {tables})"
        )
    };
    let sql = format!(
        "WITH RECURSIVE shown(thread_id) AS ( \
           SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NULL \
           UNION \
           SELECT transfer.source_thread_id FROM orchestration_v2_projection_context_transfers AS transfer \
           JOIN orchestration_v2_projection_threads AS target ON target.thread_id = transfer.target_thread_id \
           WHERE transfer.type = 'merge_back' AND transfer.status = 'pending' AND target.deleted_at IS NULL \
           UNION \
           SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId') FROM shown \
           JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id \
           WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run' \
         ), \
         candidate(thread_id) AS ({candidate}) \
         SELECT thread.thread_id FROM candidate \
         JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = candidate.thread_id \
         WHERE thread.deleted_at IS NOT NULL \
           AND thread.thread_id NOT IN (SELECT thread_id FROM shown WHERE thread_id IS NOT NULL) \
           AND NOT EXISTS ( \
             SELECT 1 FROM orchestration_v2_effect_outbox AS effect \
             WHERE effect.thread_id = thread.thread_id AND effect.status IN ('pending', 'running') \
               AND effect.effect_type NOT IN ('thread-content.purge', 'thread-title.generate')) \
           AND NOT EXISTS ( \
             SELECT 1 FROM orchestration_v2_projection_subagents AS task \
             JOIN orchestration_v2_projection_threads AS parent ON parent.thread_id = task.thread_id \
             WHERE task.child_thread_id = thread.thread_id \
               AND task.status IN ('idle', 'pending', 'running', 'waiting') AND parent.deleted_at IS NULL) \
           AND {leftovers}"
    );
    let mut stmt = db.prepare(&sql)?;
    // Bound first: the rows borrow `stmt`, which must outlive the match.
    #[allow(clippy::let_and_return)]
    let rows = match deleted {
        Some(id) => stmt.query_map([id], |r| r.get::<_, String>(0))?.collect(),
        None => stmt.query_map(params![rusqlite::types::Null, DELETED_THREAD_TITLE], |r| r.get::<_, String>(0))?.collect(),
    };
    rows
}

/// The original's `drain`: delete batches of 50 until one comes back short; returns the row count.
fn drain(db: &Connection, sql: &str, args: impl rusqlite::Params + Clone) -> rusqlite::Result<usize> {
    let mut total = 0;
    loop {
        let mut stmt = db.prepare(sql)?;
        let n = stmt.query_map(args.clone(), |_| Ok(()))?.count();
        total += n;
        if n < PURGE_BATCH_SIZE {
            return Ok(total);
        }
    }
}

/// `purgeThreads`: removes the conversation of each purgeable deleted thread, leaving the tombstone.
/// Returns the number of rows purged from the content tables and the event log.
pub fn purge_threads(db: &Connection, deleted: Option<&str>, now: &str) -> rusqlite::Result<usize> {
    let mut purged = 0;
    for thread in purgeable_threads(db, deleted)? {
        let t = thread.as_str();
        // Each statement commits on its own, and each checks again that the thread is still deleted.
        let still = "EXISTS (SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?1 AND deleted_at IS NOT NULL)";
        let tombstone = "(SELECT json_remove(json_set(payload_json, '$.title', ?2), '$.guestShare') \
                         FROM orchestration_v2_projection_threads WHERE thread_id = ?1)";
        db.execute(
            &format!(
                "UPDATE orchestration_events SET payload_json = json_remove(json_set(payload_json, '$.title', ?2), '$.guestShare') \
                 WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1 \
                   AND event_type IN ('thread.created', 'thread.deleted') AND {still}"
            ),
            params![t, DELETED_THREAD_TITLE],
        )?;
        // The head row only holds the stream's position, so any other head becomes the tombstone.
        db.execute(
            &format!(
                "UPDATE orchestration_events SET event_type = 'thread.deleted', payload_json = {tombstone}, metadata_json = '{{}}' \
                 WHERE sequence = (SELECT MAX(sequence) FROM orchestration_events \
                     WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1) \
                   AND event_type NOT IN ('thread.created', 'thread.deleted') \
                   AND NOT (event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running') \
                   AND {still}"
            ),
            params![t, DELETED_THREAD_TITLE],
        )?;
        for table in CONTENT_TABLES {
            purged += drain(
                db,
                &format!(
                    "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE thread_id = ?1 LIMIT {PURGE_BATCH_SIZE}) \
                     AND {still} RETURNING 1 AS purged"
                ),
                params![t],
            )?;
        }
        // Keep only what the pruner keeps for any stream; newest first, so a row borrowing its
        // prompt goes before the anchor it borrows from.
        purged += drain(
            db,
            &format!(
                "DELETE FROM orchestration_events WHERE sequence IN ( \
                   SELECT sequence FROM orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence \
                   WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1 \
                     AND event_type NOT IN ('thread.created', 'thread.deleted') \
                     AND NOT (event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running') \
                     AND sequence < (SELECT MAX(sequence) FROM orchestration_events \
                         WHERE application_event_version = 2 AND aggregate_kind = 'thread' AND stream_id = ?1) \
                   ORDER BY sequence DESC LIMIT {PURGE_BATCH_SIZE}) \
                 AND {still} RETURNING 1 AS purged"
            ),
            params![t],
        )?;
        // Settled requests can hold answers and titles; a failed one stays as the worktree marker.
        db.execute(
            &format!(
                "DELETE FROM orchestration_v2_effect_outbox WHERE thread_id = ?1 AND status IN ('succeeded', 'cancelled') AND {still}"
            ),
            params![t],
        )?;
        db.execute(
            &format!(
                "UPDATE orchestration_v2_effect_outbox SET payload_json = CASE \
                   WHEN json_type(payload_json, '$.title') = 'text' THEN json_set(payload_json, '$.title', ?2) \
                   ELSE json_remove(payload_json, '$.feedback', '$.answers') END, last_error = NULL \
                 WHERE thread_id = ?1 AND status = 'failed' AND {still}"
            ),
            params![t, DELETED_THREAD_TITLE],
        )?;
        db.execute(
            &format!(
                "UPDATE orchestration_v2_legacy_imports SET transcript_imported_at = ?2 \
                 WHERE thread_id = ?1 AND transcript_imported_at IS NULL AND {still}"
            ),
            params![t, now],
        )?;
        // Last, because the new title is what marks the purge as done.
        db.execute(
            &format!("UPDATE projection_threads SET title = ?2 WHERE thread_id = ?1 AND {still}"),
            params![t, DELETED_THREAD_TITLE],
        )?;
        db.execute(
            &format!(
                "UPDATE orchestration_v2_projection_threads SET title = ?2, payload_json = {tombstone} \
                 WHERE thread_id = ?1 AND deleted_at IS NOT NULL"
            ),
            params![t, DELETED_THREAD_TITLE],
        )?;
    }
    Ok(purged)
}

/// `purgeDeletedThread`: the purge that follows a delete.
pub fn purge_deleted_thread(db: &Connection, thread: &str, now: &str) -> rusqlite::Result<usize> {
    purge_threads(db, Some(thread), now)
}

pub const EVENT_LOG_PRUNE_MARK: &str = "event-log-prune-mark";
pub const EVENT_LOG_PRUNED_THROUGH: &str = "event-log-pruned-through";
const LEGACY_RECEIPTS_THROUGH: &str = "legacy-receipts-through";
const PAGE_SIZE: usize = 50;
/// Reconnect replay and command-id retries read this tail; older cursors resync from a snapshot.
const RETAINED_EVENT_HISTORY_MS: i64 = 24 * 60 * 60 * 1000;
const PROMPT_EVENTS: &str = "event_type IN ('subagent.updated', 'turn-item.updated') AND json_type(payload_json, '$.promptSequence') = 'integer'";

/// `pruneEvents`: deletes events up to `through` that no replay, stream head or borrowed prompt needs.
fn prune_events(db: &Connection, through: i64, head: i64) -> rusqlite::Result<usize> {
    use std::collections::HashSet;
    let mut referenced: HashSet<i64> = HashSet::new();
    let mut collect = |sql: &str, args: &[i64]| -> rusqlite::Result<()> {
        let mut stmt = db.prepare(sql)?;
        for row in stmt.query_map(rusqlite::params_from_iter(args), |r| r.get::<_, i64>(0))? {
            referenced.insert(row?);
        }
        Ok(())
    };
    // Anchors whose prompt later rows borrow through promptSequence.
    collect(
        &format!("SELECT json_extract(payload_json, '$.promptSequence') FROM orchestration_events WHERE sequence > ?1 AND sequence <= ?2 AND {PROMPT_EVENTS}"),
        &[through, head],
    )?;
    // Stream heads at or below the boundary are kept, so the anchors they borrow must stay too.
    collect(
        "SELECT json_extract(event.payload_json, '$.promptSequence') FROM (SELECT MAX(sequence) AS sequence FROM orchestration_events GROUP BY aggregate_kind, stream_id) AS heads \
         JOIN orchestration_events AS event ON event.sequence = heads.sequence \
         WHERE heads.sequence <= ?1 AND event.event_type IN ('subagent.updated', 'turn-item.updated') AND json_type(event.payload_json, '$.promptSequence') = 'integer'",
        &[through],
    )?;
    let mut references_through = head;
    let mut deleted = 0;
    let mut cursor = 0;
    while cursor < through {
        let rows: Vec<(i64, i64)> = db
            .prepare(
                "SELECT event.sequence, CASE \
                   WHEN event.application_event_version = 1 THEN 0 \
                   WHEN event.event_type = 'thread.created' THEN 0 \
                   WHEN event.event_type = 'run.updated' AND json_extract(event.payload_json, '$.status') = 'running' THEN 0 \
                   WHEN event.sequence = (SELECT MAX(newer.sequence) FROM orchestration_events AS newer \
                     WHERE newer.aggregate_kind = event.aggregate_kind AND newer.stream_id = event.stream_id) THEN 0 \
                   ELSE 1 END AS prunable \
                 FROM orchestration_events AS event WHERE event.sequence > ?1 AND event.sequence <= ?2 \
                 ORDER BY event.sequence ASC LIMIT ?3",
            )?
            .query_map(params![cursor, through, PAGE_SIZE as i64], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        let candidates: Vec<i64> = rows.iter().filter(|r| r.1 == 1).map(|r| r.0).collect();
        if !candidates.is_empty() {
            let tx = db.unchecked_transaction()?;
            // Rows appended since the reference scan may borrow a prompt from a candidate.
            let appended: Vec<(i64, Option<i64>)> = tx
                .prepare(&format!(
                    "SELECT sequence, CASE WHEN {PROMPT_EVENTS} THEN json_extract(payload_json, '$.promptSequence') END \
                     FROM orchestration_events WHERE sequence > ?1"
                ))?
                .query_map([references_through], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?;
            for (sequence, prompt) in appended {
                if let Some(p) = prompt {
                    referenced.insert(p);
                }
                references_through = references_through.max(sequence);
            }
            for sequence in candidates.iter().filter(|s| !referenced.contains(s)) {
                tx.execute("DELETE FROM orchestration_events WHERE sequence = ?1", [sequence])?;
                deleted += 1;
            }
            tx.commit()?;
        }
        if rows.len() < PAGE_SIZE {
            break;
        }
        cursor = rows.last().map_or(through, |r| r.0);
    }
    Ok(deleted)
}

/// `pruneImportedLegacyHistory`: v1 events and legacy receipts of threads whose transcript is imported.
/// Returns (events deleted, receipts deleted, newest legacy receipt a pass left).
fn prune_imported_legacy_history(db: &Connection, through: i64, through_receipt_rowid: i64) -> rusqlite::Result<(usize, usize, i64)> {
    let (mut events, mut receipts, mut legacy_through) = (0, 0, 0);
    let mut cursor = 0;
    loop {
        let rows: Vec<(i64, i64)> = db
            .prepare(
                "SELECT event.sequence, event.aggregate_kind = 'thread' AND EXISTS ( \
                   SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import \
                   WHERE legacy_import.thread_id = event.stream_id AND legacy_import.transcript_imported_at IS NOT NULL) AS imported \
                 FROM orchestration_events AS event INDEXED BY idx_orchestration_events_application_sequence \
                 WHERE event.application_event_version = 1 AND event.sequence > ?1 AND event.sequence <= ?2 \
                 ORDER BY event.sequence ASC LIMIT ?3",
            )?
            .query_map(params![cursor, through, PAGE_SIZE as i64], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<Result<_, _>>()?;
        for (sequence, _) in rows.iter().filter(|r| r.1 == 1) {
            db.execute("DELETE FROM orchestration_events WHERE sequence = ?1", [sequence])?;
            events += 1;
        }
        if rows.len() < PAGE_SIZE {
            break;
        }
        cursor = rows.last().map_or(cursor, |r| r.0);
    }
    let mut cursor = 0;
    loop {
        let rows: Vec<(i64, String, i64, i64)> = db
            .prepare(
                "SELECT receipt.rowid, receipt.command_id, \
                   receipt.command_type = 'legacy' AND receipt.aggregate_kind = 'thread' AS legacy, \
                   receipt.command_type = 'legacy' AND receipt.aggregate_kind = 'thread' AND EXISTS ( \
                     SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import \
                     WHERE legacy_import.thread_id = receipt.aggregate_id AND legacy_import.transcript_imported_at IS NOT NULL) AS imported \
                 FROM orchestration_command_receipts AS receipt WHERE receipt.rowid > ?1 AND receipt.rowid <= ?2 \
                 ORDER BY receipt.rowid ASC LIMIT ?3",
            )?
            .query_map(params![cursor, through_receipt_rowid, PAGE_SIZE as i64], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<Result<_, _>>()?;
        for (row_id, _, legacy, imported) in &rows {
            if *legacy == 1 && *imported == 0 {
                legacy_through = *row_id;
            }
        }
        for (_, command_id, _, _) in rows.iter().filter(|r| r.3 == 1) {
            db.execute("DELETE FROM orchestration_command_receipts WHERE command_id = ?1", [command_id])?;
            receipts += 1;
        }
        if rows.len() < PAGE_SIZE {
            break;
        }
        cursor = rows.last().map_or(cursor, |r| r.0);
    }
    Ok((events, receipts, legacy_through))
}

#[derive(Debug, PartialEq, Eq)]
pub struct PruneSummary {
    pub deleted_event_count: usize,
    pub deleted_receipt_count: usize,
    pub purged_row_count: usize,
    pub reclaimable_bytes: i64,
}

/// `pruneEventStore`: a pass prunes through the mark the previous pass left once that mark is a
/// day old, so at least a day of events always remains. Receipts stay for idempotency.
pub fn prune_event_store(db: &Connection, now: chrono::DateTime<chrono::Utc>) -> rusqlite::Result<PruneSummary> {
    let now_iso = now.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    let meta = |name: &str| -> Option<(i64, String)> {
        db.query_row(
            "SELECT last_sequence, updated_at FROM orchestration_v2_projection_metadata WHERE projection_name = ?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .ok()
    };
    let projected = meta("thread-projections").map_or(0, |m| m.0);
    let mark = meta(EVENT_LOG_PRUNE_MARK);
    let pruned_through = meta(EVENT_LOG_PRUNED_THROUGH).map_or(0, |m| m.0);
    let legacy_receipts_through = meta(LEGACY_RECEIPTS_THROUGH).map(|m| m.0);
    let head: i64 = db.query_row("SELECT COALESCE((SELECT MAX(sequence) FROM orchestration_events), 0)", [], |r| r.get(0))?;
    let receipt_row_id: i64 = db.query_row("SELECT COALESCE((SELECT MAX(rowid) FROM orchestration_command_receipts), 0)", [], |r| r.get(0))?;

    let mut deleted_event_count = 0;
    // An unparseable mark is never due (the original compares against NaN).
    let mark_is_due = mark.as_ref().is_some_and(|m| {
        chrono::DateTime::parse_from_rfc3339(&m.1).is_ok_and(|at| now.timestamp_millis() - at.timestamp_millis() >= RETAINED_EVENT_HISTORY_MS)
    });
    if let (Some(mark), true) = (&mark, mark_is_due) {
        let through = mark.0.min(projected).max(pruned_through);
        if through > pruned_through {
            // Publish the boundary first so resuming clients take a snapshot, never a partial replay.
            write_metadata(db, EVENT_LOG_PRUNED_THROUGH, through, &now_iso)?;
        }
        deleted_event_count += prune_events(db, through, head)?;
    }
    if mark.is_none() || mark_is_due {
        write_metadata(db, EVENT_LOG_PRUNE_MARK, head, &now_iso)?;
    }
    // Catches threads deleted before purging existed; runs first so the legacy prune takes their v1 events.
    let purged_row_count = purge_threads(db, None, &now_iso)?;
    let (events, receipts, legacy_through) =
        prune_imported_legacy_history(db, head, receipt_row_id.min(legacy_receipts_through.unwrap_or(receipt_row_id)))?;
    deleted_event_count += events;
    if Some(legacy_through) != legacy_receipts_through {
        write_metadata(db, LEGACY_RECEIPTS_THROUGH, legacy_through, &now_iso)?;
    }
    let freelist: i64 = db.query_row("PRAGMA freelist_count", [], |r| r.get(0))?;
    let page_size: i64 = db.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    Ok(PruneSummary { deleted_event_count, deleted_receipt_count: receipts, purged_row_count, reclaimable_bytes: freelist * page_size })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs the op named by `T3_MAINT_OP` ("sweep" or a thread id) on `T3_MAINT_DB` and writes the
    /// purged count to `T3_MAINT_OUT`; `scripts/check-maintenance.mjs` compares the database after.
    #[test]
    #[ignore = "driven by scripts/check-maintenance.mjs"]
    fn maintenance_purge() {
        let (Ok(path), Ok(op), Ok(out)) = (std::env::var("T3_MAINT_DB"), std::env::var("T3_MAINT_OP"), std::env::var("T3_MAINT_OUT")) else {
            return;
        };
        let db = Connection::open(path).unwrap();
        let now = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        if op == "@prune" {
            let s = prune_event_store(&db, chrono::Utc::now()).unwrap();
            let json = serde_json::json!({ "deletedEventCount": s.deleted_event_count, "deletedReceiptCount": s.deleted_receipt_count, "purgedRowCount": s.purged_row_count, "reclaimableBytes": s.reclaimable_bytes });
            return std::fs::write(out, json.to_string()).unwrap();
        }
        let n = if op == "sweep" { purge_threads(&db, None, &now) } else { purge_deleted_thread(&db, &op, &now) }.unwrap();
        std::fs::write(out, n.to_string()).unwrap();
    }
}
