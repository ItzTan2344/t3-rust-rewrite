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
        let n = if op == "sweep" { purge_threads(&db, None, &now) } else { purge_deleted_thread(&db, &op, &now) }.unwrap();
        std::fs::write(out, n.to_string()).unwrap();
    }
}
