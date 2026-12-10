//! ProjectionStore.retainedWindowRows with every window option the thread snapshot passes: the row
//! limit, the user-turn limit (whole turns from the boundary on) and deferred work (completed work
//! groups longer than THREAD_HISTORY_INLINE_WORK_ITEM_LIMIT keep their first row, which carries a
//! `deferredWork` stub). The SQL is the original's, with its interpolations as named parameters.

use base64::Engine as _;
use rusqlite::Connection;
use rusqlite::types::Value as Sql;
use serde_json::{Value, json};

use crate::schema::schemas;
use crate::thread_projection::{Window, bind, column};

/// threadHistoryPaging THREAD_HISTORY_TURN_SNAPSHOT_ROW_LIMIT (`maxTurnItems + 2`).
const TURN_SNAPSHOT_ROW_LIMIT: i64 = 502;

const ELIGIBLE_SQL: &str = r"WITH eligible AS NOT MATERIALIZED (
  SELECT item.rowid AS item_rowid, item.payload_json, item.ordinal, item.turn_item_id,
    item.run_id, item.node_id, item.type, item.status, item.inline_work_output,
    run.status AS run_status,
    attempt.attempt_id, attempt.status AS attempt_status
  FROM orchestration_v2_projection_turn_items AS item
  LEFT JOIN orchestration_v2_projection_runs AS run
    ON run.run_id = item.run_id
  LEFT JOIN orchestration_v2_projection_nodes AS node
    ON :defer = 1 AND node.node_id = item.node_id
  LEFT JOIN orchestration_v2_projection_run_attempts AS attempt
    ON :defer = 1 AND attempt.attempt_id = (
      SELECT attempt_id FROM orchestration_v2_projection_run_attempts
      WHERE run_id = item.run_id AND root_node_id = COALESCE(node.root_node_id, item.node_id)
      ORDER BY attempt_ordinal DESC LIMIT 1
    )
  WHERE item.thread_id = :t
    AND item.ordinal <= COALESCE(
      (SELECT ordinal FROM orchestration_v2_projection_turn_items
       WHERE thread_id = :t AND turn_item_id = :anchor LIMIT 1),
      9223372036854775807
    )
    AND (:req IS NOT NULL OR run.status IS NULL OR run.status <> 'rolled_back')
    AND NOT (
      item.type = 'user_message'
      AND (
        COALESCE(run.status IN ('queued', 'cancelled'), 0)
        OR (
          run.status = 'rolled_back'
          AND EXISTS (
            SELECT 1 FROM orchestration_v2_projection_run_attempts AS attempt
            WHERE attempt.run_id = run.run_id AND attempt.status = 'cancelled'
          )
        )
      )
      AND json_extract(item.payload_json, '$.inputIntent') = 'queued_turn'
      AND (run.status = 'queued' OR json_extract(run.payload_json, '$.startedAt') IS NULL)
    )
    AND (
      :req IS NULL
      OR (
        item.run_id IS NULL
        AND EXISTS (
          SELECT 1 FROM orchestration_v2_projection_threads AS source_thread
          WHERE source_thread.thread_id = item.thread_id
            AND json_extract(source_thread.payload_json, '$.historyOrigin') = 'v1_import'
        )
      )
      OR (
        run.ordinal <= (
          SELECT required_run.ordinal FROM orchestration_v2_projection_runs AS required_run
          WHERE required_run.thread_id = item.thread_id AND required_run.run_id = :req
          LIMIT 1
        )
        AND run.run_id IN (SELECT value FROM json_each(:forks))
      )
    )
    AND NOT (
      item.type = 'run_interrupt_result'
      AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_run_attempts AS attempt
        WHERE attempt.run_id = item.run_id AND attempt.root_node_id = item.node_id
          AND attempt.status = 'superseded'
      )
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items AS request
        WHERE request.thread_id = item.thread_id AND request.run_id = item.run_id
          AND request.type = 'run_interrupt_request' AND request.status <> 'cancelled'
      )
    )
)";

// Resolve anchors separately: repeated CTE expansion exceeds SQLite's subquery limit.
const ANCHORS_SQL: &str = r", run_starts AS (
  SELECT start.ordinal, start.type
  FROM orchestration_v2_projection_runs AS recent_run
  CROSS JOIN eligible AS start ON start.item_rowid = (
    SELECT first_input.rowid
    FROM orchestration_v2_projection_turn_items AS first_input
    WHERE first_input.run_id = recent_run.run_id
      AND first_input.type IN ('user_message', 'notification')
    ORDER BY first_input.ordinal
    LIMIT 1
  )
  WHERE recent_run.thread_id = :t
    AND recent_run.ordinal <= COALESCE(
      (
        SELECT anchor_run.ordinal
        FROM orchestration_v2_projection_turn_items AS anchor_item
        JOIN orchestration_v2_projection_runs AS anchor_run
          ON anchor_run.run_id = anchor_item.run_id
        WHERE anchor_item.thread_id = :t
          AND anchor_item.turn_item_id = :anchor
        LIMIT 1
      ),
      9223372036854775807
    )
    AND :utl IS NOT NULL
  ORDER BY recent_run.ordinal DESC
  LIMIT 152
), turn_anchors AS (
  SELECT ordinal, payload_json
  FROM (
    SELECT ordinal, payload_json
    FROM eligible
    WHERE type = 'user_message'
      AND json_extract(payload_json, '$.inputIntent') IN ('turn_start', 'queued_turn')
      AND :utl IS NOT NULL
    ORDER BY ordinal DESC
    LIMIT 152
  )
  UNION ALL
  SELECT ordinal, NULL FROM run_starts WHERE type = 'notification'
  ORDER BY ordinal DESC
  LIMIT 152
), user_anchors AS (
  SELECT ordinal
  FROM turn_anchors
  WHERE json_extract(payload_json, '$.createdBy') = 'user'
  ORDER BY ordinal DESC
  LIMIT :utl2
), boundary AS (
  SELECT CASE
    WHEN COUNT(*) >= :utl2 THEN MIN(ordinal)
    WHEN (SELECT COUNT(*) FROM turn_anchors) >= 152
      THEN (SELECT MIN(ordinal) FROM turn_anchors)
    ELSE 0
  END AS ordinal
  FROM user_anchors
)
SELECT ordinal, (SELECT MAX(ordinal) FROM user_anchors) AS latest FROM boundary";

// The newest rows sure to keep their own row; folding starts at the latest segment start of each
// run that reaches them.
const TAIL_SQL: &str = r", live_run AS (
  SELECT live.run_id FROM orchestration_v2_projection_runs AS live
  WHERE live.thread_id = :t
    AND live.status IN ('queued','preparing','starting','running','waiting')
    AND :req IS NULL
    AND NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_run_attempts
      WHERE run_id = live.run_id AND status = 'superseded'
    )
  ORDER BY +live.ordinal ASC LIMIT 1
), visible_tail AS (
  SELECT ordinal FROM (
    SELECT ordinal FROM eligible
    WHERE ordinal >= :boundary
      AND type NOT IN ('command_execution', 'reasoning', 'file_change', 'file_search', 'web_search', 'dynamic_tool')
    ORDER BY ordinal DESC
    LIMIT :tail_rows
  )
  UNION
  SELECT ordinal FROM (
    SELECT live_item.ordinal
    FROM orchestration_v2_projection_turn_items AS live_item
    WHERE live_item.run_id = (SELECT run_id FROM live_run)
      AND +live_item.thread_id = :t
      AND live_item.ordinal >= :boundary
      AND live_item.ordinal <= COALESCE(
        (
          SELECT ordinal FROM orchestration_v2_projection_turn_items
          WHERE thread_id = :t
            AND turn_item_id = :anchor
          LIMIT 1
        ),
        9223372036854775807
      )
    ORDER BY live_item.ordinal DESC
    LIMIT :tail_rows
  )
  ORDER BY ordinal DESC
  LIMIT :tail_rows
), turn AS (
  SELECT (
    SELECT COUNT(*) FROM visible_tail WHERE ordinal >= :latest
  ) > 500 AS long_turn
), tail AS (
  SELECT visible_tail.ordinal FROM visible_tail
  ORDER BY visible_tail.ordinal DESC
  LIMIT 1 OFFSET (
    SELECT MAX(CASE WHEN long_turn THEN :limit ELSE :tail_rows END, 1) - 1
    FROM turn
  )
), tail_runs AS (
  SELECT DISTINCT item.run_id
  FROM tail CROSS JOIN eligible AS item
  WHERE item.ordinal >= tail.ordinal AND item.run_id IS NOT NULL
)
SELECT MIN(MIN(CASE
  WHEN (
    SELECT status FROM orchestration_v2_projection_runs
    WHERE run_id = tail_runs.run_id
  ) IS NOT 'completed' AND NOT EXISTS (
    SELECT 1 FROM orchestration_v2_projection_run_attempts
    WHERE run_id = tail_runs.run_id AND status = 'superseded'
  ) THEN tail.ordinal
  ELSE COALESCE(
    (
      SELECT start.ordinal FROM eligible AS start
      WHERE start.run_id = tail_runs.run_id AND start.type = 'user_message'
        AND start.ordinal <= tail.ordinal
      ORDER BY start.ordinal DESC LIMIT 1
    ),
    (
      SELECT MIN(first.ordinal) FROM orchestration_v2_projection_turn_items AS first
      WHERE first.thread_id = :t AND first.run_id = tail_runs.run_id
    ),
    tail.ordinal
  )
END, tail.ordinal)) AS ordinal, (SELECT long_turn FROM turn) AS long_turn
FROM tail LEFT JOIN tail_runs";

const RETAINED_SQL: &str = r", blocked_runs AS MATERIALIZED (
  SELECT DISTINCT run_id FROM orchestration_v2_projection_turn_items
  WHERE thread_id = :t AND run_id IS NOT NULL
    AND :defer = 1
    AND run_id IN (
      SELECT run_id FROM eligible
      WHERE ordinal >= :work_start AND run_id IS NOT NULL
        AND (run_status = 'completed' OR attempt_status = 'superseded')
    )
    AND ((type IN ('run_interrupt_request', 'run_interrupt_result') AND status <> 'cancelled')
      OR (type = 'error' AND status = 'failed' AND parent_item_id IS NULL))
), work_segments AS (
  SELECT item_rowid, ordinal, turn_item_id, run_id, type, attempt_id,
    MAX(CASE WHEN type = 'user_message' THEN ordinal ELSE 0 END)
      OVER (PARTITION BY run_id ORDER BY ordinal) AS segment,
    CASE WHEN status = 'completed' AND (run_status = 'completed' OR attempt_status = 'superseded')
      AND type IN ('command_execution', 'reasoning', 'file_change', 'file_search', 'web_search', 'dynamic_tool')
      AND inline_work_output = 0
      AND run_id NOT IN (SELECT run_id FROM blocked_runs)
      THEN 1 ELSE 0 END AS can_defer
  FROM eligible AS item
  WHERE :defer = 1
    AND :has_latest = 1
    AND ordinal >= :work_start
), deferred_work AS (
  SELECT run_id, segment, attempt_id, MIN(ordinal) AS first_ordinal,
    MAX(ordinal) AS last_ordinal, COUNT(*) AS item_count
  FROM work_segments WHERE can_defer = 1
  GROUP BY run_id, segment, attempt_id HAVING COUNT(*) > 150
), window_items AS NOT MATERIALIZED (
  SELECT item_rowid, ordinal, turn_item_id, run_id, type
  FROM eligible WHERE :defer = 0
    OR :has_latest = 0
  UNION ALL
  SELECT item.item_rowid, item.ordinal, item.turn_item_id, item.run_id, item.type
  FROM work_segments item LEFT JOIN deferred_work deferred
    ON deferred.run_id = item.run_id AND deferred.segment = item.segment
    AND deferred.attempt_id IS item.attempt_id
  WHERE item.can_defer = 0 OR deferred.run_id IS NULL OR item.ordinal = deferred.first_ordinal
), latest_user_turn AS (
  SELECT COUNT(*) AS row_count
  FROM (
    SELECT 1
    FROM window_items
    WHERE ordinal >= :latest
    LIMIT 501
  )
), selected AS (
  SELECT item_rowid, ordinal, turn_item_id, run_id, type
  FROM window_items
  WHERE ordinal >= :boundary
  ORDER BY ordinal DESC, turn_item_id DESC
  LIMIT CASE
    WHEN :limit = 0 THEN 0
    WHEN :long_turn = 1 THEN :limit
    WHEN (SELECT row_count FROM latest_user_turn)
      BETWEEN 1 AND 500
      THEN 502
    ELSE :limit
  END
), retained AS MATERIALIZED (
  SELECT item_rowid, ordinal, turn_item_id FROM selected
  UNION
  SELECT request.rowid AS item_rowid, request.ordinal, request.turn_item_id
  FROM orchestration_v2_projection_turn_items AS request
  WHERE request.run_id IN (
      SELECT run_id FROM selected
      WHERE type = 'run_interrupt_result' AND run_id IS NOT NULL
    )
    AND request.type = 'run_interrupt_request' AND request.status <> 'cancelled'
  UNION
  SELECT latest.item_rowid, latest.ordinal, latest.turn_item_id
  FROM (
    SELECT rowid AS item_rowid, ordinal, turn_item_id
    FROM orchestration_v2_projection_turn_items
    WHERE thread_id = :t
      AND :anchor IS NULL
      AND :req IS NULL
    ORDER BY ordinal DESC, turn_item_id DESC
    LIMIT 1
  ) AS latest
  ORDER BY ordinal ASC, turn_item_id ASC
)";

const ITEMS_SQL: &str = r"
SELECT item.payload_json, tail.turn_item_id AS work_last_id,
  deferred.last_ordinal AS work_last_ordinal, deferred.item_count AS work_item_count
FROM retained
CROSS JOIN orchestration_v2_projection_turn_items AS item
  ON item.rowid = retained.item_rowid
LEFT JOIN deferred_work deferred ON deferred.run_id = item.run_id
  AND deferred.first_ordinal = item.ordinal
LEFT JOIN orchestration_v2_projection_turn_items tail
  ON tail.turn_item_id = (
    SELECT turn_item_id FROM orchestration_v2_projection_turn_items
    WHERE thread_id = item.thread_id AND ordinal = deferred.last_ordinal
    ORDER BY turn_item_id DESC LIMIT 1
  )
ORDER BY retained.ordinal ASC, retained.turn_item_id ASC";

fn opt(value: Option<i64>) -> Sql {
    value.map_or(Sql::Null, Sql::Integer)
}

/// The `retained` CTE chain (ends after `retained`) and the parameters it binds.
pub(crate) fn retained_rows(
    db: &Connection,
    thread_id: &str,
    window: &Window,
) -> Option<(String, Vec<(&'static str, Sql)>)> {
    let mut params: Vec<(&'static str, Sql)> = vec![
        ("t", Sql::Text(thread_id.to_owned())),
        ("anchor", window.anchor.clone().map_or(Sql::Null, Sql::Text)),
        (
            "req",
            window.required_run.clone().map_or(Sql::Null, Sql::Text),
        ),
        (
            "forks",
            Sql::Text(window.fork_run_ids.clone().unwrap_or_else(|| "[]".into())),
        ),
        ("defer", Sql::Integer(i64::from(window.defer_work))),
        ("utl", opt(window.user_turn_limit)),
        (
            "utl2",
            Sql::Integer(window.user_turn_limit.unwrap_or(0) + 2),
        ),
        ("limit", Sql::Integer(window.row_limit)),
    ];
    // With no user-turn limit no turn anchor qualifies: the boundary is 0 and there is no latest.
    let (boundary, latest) = if window.user_turn_limit.is_some() {
        let mut statement = db.prepare(&format!("{ELIGIBLE_SQL}{ANCHORS_SQL}")).ok()?;
        bind(&mut statement, &params)?;
        let mut rows = statement.raw_query();
        let row = rows.next().ok()??;
        (
            row.get::<_, i64>(0).ok()?,
            row.get::<_, Option<i64>>(1).ok()?,
        )
    } else {
        (0, None)
    };
    let tail_rows = window.row_limit.max(TURN_SNAPSHOT_ROW_LIMIT);
    params.extend([
        ("boundary", Sql::Integer(boundary)),
        ("latest", opt(latest)),
        ("has_latest", Sql::Integer(i64::from(latest.is_some()))),
        ("tail_rows", Sql::Integer(tail_rows)),
    ]);
    let (tail_ordinal, long_turn) =
        if window.defer_work && latest.is_some() && window.row_limit >= 0 {
            let mut statement = db.prepare(&format!("{ELIGIBLE_SQL}{TAIL_SQL}")).ok()?;
            bind(&mut statement, &params)?;
            let mut rows = statement.raw_query();
            let row = rows.next().ok()??;
            (
                row.get::<_, Option<i64>>(0).ok()?,
                row.get::<_, Option<i64>>(1).ok()? == Some(1),
            )
        } else {
            (None, false)
        };
    params.extend([
        (
            "work_start",
            Sql::Integer(boundary.max(tail_ordinal.unwrap_or(0))),
        ),
        ("long_turn", Sql::Integer(i64::from(long_turn))),
    ]);
    Some((format!("{ELIGIBLE_SQL}{RETAINED_SQL}"), params))
}

/// The window's turn items in order, a deferred group's first row with its `deferredWork` stub.
pub(crate) fn window_turn_items(
    db: &Connection,
    thread_id: &str,
    window: &Window,
) -> Option<Vec<Value>> {
    let (sql, params) = retained_rows(db, thread_id, window)?;
    let mut statement = db.prepare(&format!("{sql}{ITEMS_SQL}")).ok()?;
    bind(&mut statement, &params)?;
    let mut rows = statement.raw_query();
    let mut out = Vec::new();
    while let Some(row) = rows.next().ok()? {
        let mut item = schemas()
            .decode_json("turnItem", &row.get::<_, String>(0).ok()?)
            .ok()?;
        let last_id = row.get::<_, Option<String>>(1).ok()?;
        let last_ordinal = row.get::<_, Option<i64>>(2).ok()?;
        let count = row.get::<_, Option<i64>>(3).ok()?;
        if let (Some(last_id), Some(last_ordinal), Some(count)) = (last_id, last_ordinal, count) {
            let cursor = history_cursor(0, thread_id, &last_id, last_ordinal, None, true);
            item.as_object_mut()?.insert(
                "deferredWork".into(),
                json!({ "cursor": cursor, "itemCount": count, "lastOrdinal": last_ordinal }),
            );
        }
        out.push(item);
    }
    Some(out)
}

/// threadHistoryPaging encodeThreadHistoryCursor: base64url of `{v, seq, st, si, p, o?, inclusive?}`.
pub(crate) fn history_cursor(
    seq: i64,
    st: &str,
    si: &str,
    p: i64,
    o: Option<i64>,
    inclusive: bool,
) -> String {
    let (st, si) = (Value::from(st), Value::from(si));
    let o = o.map(|o| format!(",\"o\":{o}")).unwrap_or_default();
    let inclusive = if inclusive { ",\"inclusive\":true" } else { "" };
    let json = format!("{{\"v\":1,\"seq\":{seq},\"st\":{st},\"si\":{si},\"p\":{p}{o}{inclusive}}}");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
}

/// The inherited row count a filled local page needs (ProjectionStore.readProjection): `None`
/// when the source is itself a run fork, which reads its ancestry instead.
pub(crate) fn inherited_row_count(
    db: &Connection,
    source: &str,
    source_run: &str,
    window: &Window,
) -> Option<Option<i64>> {
    let (sql, mut params) = retained_rows(db, source, window)?;
    params.push(("src_run", Sql::Text(source_run.to_owned())));
    column::<Option<i64>>(
        db,
        &format!(
            "{sql}
SELECT CASE
  WHEN json_extract(source.payload_json, '$.forkedFrom.type') = 'run' THEN NULL
  WHEN NOT EXISTS (
    SELECT 1 FROM orchestration_v2_projection_runs
    WHERE thread_id = source.thread_id AND run_id = :src_run
  ) THEN 0
  ELSE (SELECT COUNT(*) FROM retained)
END AS inherited_rows
FROM orchestration_v2_projection_threads AS source
WHERE source.thread_id = :t"
        ),
        &params,
    )
    .map(|rows| rows.into_iter().next().flatten())
}
