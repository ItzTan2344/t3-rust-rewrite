// Differential check of app/src/maintenance.rs: one seeded database (deleted threads that are and are
// not purgeable) is copied; the original ProjectionMaintenance purges one copy, Rust the other, and
// every table must match afterwards, as must the purged-row count.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-maintenance.mjs
// Needs the scaffold file apps/server/src/orchestration-v2/maintenanceOracle.ts (rust/scaffold).
import { execFileSync } from "node:child_process";
import { copyFileSync, existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "../../apps/server/src/orchestration-v2/maintenanceOracle.ts";

const manifest = join(import.meta.dirname, "../app/Cargo.toml");
const cargo = (env) =>
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", manifest, "maintenance_purge", "--", "--ignored", "--nocapture"], { stdio: "inherit", env: { ...process.env, ...env } });
const dir = mkdtempSync(join(tmpdir(), "t3-maintenance-check-"));
const T0 = "2020-01-01T00:00:00.000Z";
const J = JSON.stringify;

function seed(path) {
  const db = new DatabaseSync(path);
  const ins = (table, row) => {
    const keys = Object.keys(row);
    db.prepare(`INSERT INTO ${table} (${keys.join(",")}) VALUES (${keys.map(() => "?").join(",")})`).run(...Object.values(row));
  };
  let ev = 0;
  const versions = {};
  const event = (thread, type, payload, version = 2) => {
    versions[thread] = (versions[thread] ?? 0) + 1;
    ins("orchestration_events", { event_id: `e${++ev}`, aggregate_kind: "thread", stream_id: thread, stream_version: versions[thread], event_type: type, occurred_at: T0, actor_kind: "user", payload_json: J(payload), metadata_json: J({ keep: "me" }), application_event_version: version });
  };
  const thread = (id, { deleted = true, title = `Title ${id}`, extra = {} } = {}) => {
    ins("orchestration_v2_projection_threads", { thread_id: id, project_id: "p", title, default_provider: "codex", runtime_mode: "full-access", interaction_mode: "default", created_at: T0, updated_at: T0, deleted_at: deleted ? T0 : null, payload_json: J({ id, title, guestShare: { token: "t" }, ...extra }) });
    ins("projection_threads", { thread_id: id, project_id: "p", title, created_at: T0, updated_at: T0 });
  };
  const content = (id, n) => {
    for (let i = 0; i < n; i++) {
      ins("orchestration_v2_projection_turn_items", { turn_item_id: `${id}-i${i}`, thread_id: id, ordinal: i, type: "message", status: "done", updated_at: T0, payload_json: "{}" });
      ins("orchestration_v2_projection_messages", { message_id: `${id}-m${i}`, thread_id: id, role: "user", streaming: 0, created_at: T0, updated_at: T0, payload_json: J({ text: "secret" }) });
      ins("orchestration_v2_turn_item_positions", { thread_id: id, turn_item_id: `${id}-i${i}`, ordinal: i });
      ins("projection_thread_messages", { message_id: `${id}-v${i}`, thread_id: id, role: "user", text: "secret", is_streaming: 0, created_at: T0, updated_at: T0 });
    }
    ins("orchestration_v2_projection_runs", { run_id: `${id}-r`, thread_id: id, ordinal: 1, provider: "codex", status: "done", requested_at: T0, payload_json: "{}" });
    ins("orchestration_v2_projection_nodes", { node_id: `${id}-n`, thread_id: id, root_node_id: `${id}-n`, kind: "run", status: "done", payload_json: "{}" });
    ins("orchestration_v2_projection_plans", { plan_id: `${id}-p`, thread_id: id, node_id: `${id}-n`, kind: "plan", status: "done", payload_json: "{}" });
    ins("orchestration_v2_projection_runtime_requests", { runtime_request_id: `${id}-q`, thread_id: id, node_id: `${id}-n`, kind: "approval", status: "done", created_at: T0, payload_json: "{}" });
    ins("orchestration_v2_projection_context_handoffs", { context_handoff_id: `${id}-h`, thread_id: id, target_run_id: `${id}-r`, to_provider_thread_id: "x", strategy: "s", status: "done", updated_at: T0, payload_json: "{}" });
    ins("mcp_app_model_context", { thread_id: id, item_id: `${id}-x`, server: "s", tool: "t", text: "secret", updated_at: T0 });
  };
  const outbox = (id, status, effect_type, payload, last_error = null) =>
    ins("orchestration_v2_effect_outbox", { effect_id: `${id}-${status}-${effect_type}-${ev++}`, command_id: "c", thread_id: id, effect_type, payload_json: J(payload), status, available_at: T0, created_at: T0, updated_at: T0, last_error });
  const legacy = (id) => ins("orchestration_v2_legacy_imports", { thread_id: id, source_updated_at: T0, shell_imported_at: T0, transcript_imported_at: null });
  const lifecycle = (id, title, { head = "thread.deleted", running = false } = {}) => {
    event(id, "thread.created", { title, secret: "x" });
    event(id, "thread.metadata-updated", { title: "later", note: "x" });
    event(id, "run.updated", { status: "running", id: "r" });
    event(id, "run.updated", { status: "done", id: "r" });
    if (running) event(id, "run.updated", { status: "running", id: "r2" });
    event(id, head, { title, secret: "y" });
  };

  thread("live", { deleted: false });
  // D1: everything to purge, in batches of 50, with every outbox shape.
  thread("D1"); lifecycle("D1", "Secret"); content("D1", 120); legacy("D1");
  outbox("D1", "succeeded", "title", { title: "t" }); outbox("D1", "cancelled", "x", {});
  outbox("D1", "failed", "title", { title: "Secret", n: 1 }, "boom"); outbox("D1", "failed", "ask", { feedback: "f", answers: ["a"], keep: 1 }, "bad");
  outbox("D1", "failed", "ask", { feedback: "f" }, null); outbox("D1", "pending", "thread-content.purge", {}); outbox("D1", "running", "thread-title.generate", {});
  // A fork shown by a live thread keeps its source; the chain D4 -> D3 goes together.
  thread("D2"); lifecycle("D2", "Fork source"); content("D2", 3);
  thread("fork", { deleted: false, extra: { forkedFrom: { type: "run", threadId: "D2", runId: "r" } } });
  thread("D3"); lifecycle("D3", "Chain base"); content("D3", 2);
  thread("D4", { extra: { forkedFrom: { type: "run", threadId: "D3", runId: "r" } } }); lifecycle("D4", "Chain tip"); content("D4", 2);
  // Blocked: a pending effect, a live parent's open task, a pending merge-back.
  thread("D5"); lifecycle("D5", "Pending effect"); content("D5", 2); outbox("D5", "pending", "worktree.remove", {});
  thread("D6"); lifecycle("D6", "Child"); content("D6", 2);
  ins("orchestration_v2_projection_subagents", { subagent_id: "s", thread_id: "live", parent_node_id: "n", provider: "codex", child_thread_id: "D6", origin: "o", status: "running", updated_at: T0, payload_json: "{}" });
  thread("D7"); lifecycle("D7", "Merge source"); content("D7", 2);
  ins("orchestration_v2_projection_context_transfers", { context_transfer_id: "t", source_thread_id: "D7", target_thread_id: "live", type: "merge_back", status: "pending", updated_at: T0, payload_json: "{}" });
  // Already purged: nothing left, so the sweep leaves it alone.
  thread("D8", { title: "Deleted thread", extra: { guestShare: undefined } }); event("D8", "thread.created", { title: "Deleted thread" }); event("D8", "thread.deleted", { title: "Deleted thread" });
  // Renamed to the placeholder: its first title still sits in thread.created.
  thread("D9", { title: "Deleted thread" }); lifecycle("D9", "Real name");
  thread("D10", { title: "Deleted thread", extra: { guestShare: { token: "g" } } }); event("D10", "thread.created", { title: "Deleted thread" }); event("D10", "thread.deleted", { title: "Deleted thread" });
  // A head that is not a deletion becomes the tombstone; a running run.updated head stays.
  thread("D11"); lifecycle("D11", "Odd head", { head: "thread.metadata-updated" }); content("D11", 1);
  thread("D12"); lifecycle("D12", "Running head", { running: true }); content("D12", 1);
  // A live thread's rows are never touched.
  lifecycle("live", "Live"); content("live", 2);
  db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  db.close();
}

const PURGE_TABLES = ["orchestration_events", "orchestration_v2_projection_threads", "projection_threads", "orchestration_v2_effect_outbox", "orchestration_v2_legacy_imports", "orchestration_v2_projection_turn_items", "orchestration_v2_projection_messages", "orchestration_v2_turn_item_positions", "projection_thread_messages", "orchestration_v2_projection_runs", "orchestration_v2_projection_nodes", "orchestration_v2_projection_plans", "orchestration_v2_projection_runtime_requests", "orchestration_v2_projection_context_handoffs", "mcp_app_model_context", "orchestration_v2_projection_subagents", "orchestration_v2_projection_context_transfers"];
function dump(path, TABLES = PURGE_TABLES) {
  const db = new DatabaseSync(path, { readOnly: true });
  const out = {};
  // The purge stamps the import with the time it ran: mask it.
  const stamped = (v) => typeof v === "string" && v > "2026-01" && v < "2100";
  for (const t of TABLES) out[t] = db.prepare(`SELECT * FROM ${t} ORDER BY rowid`).all().map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, (k === "transcript_imported_at" || k === "updated_at") && stamped(v) ? "<now>" : v])));
  db.close();
  return out;
}

let failed = false;
try {
  const base = join(dir, "base.sqlite");
  await run(base, "migrate");
  seed(base);
  for (const op of ["sweep", "D1", "D4", "D5", "live"]) {
    const a = join(dir, `${op}-original.sqlite`), b = join(dir, `${op}-rust.sqlite`), out = join(dir, `${op}.count`);
    copyFileSync(base, a); copyFileSync(base, b);
    const original = await run(a, op === "sweep" ? undefined : op);
    cargo({ T3_MAINT_DB: b, T3_MAINT_OP: op, T3_MAINT_OUT: out });
    const rust = Number(readFileSync(out, "utf8"));
    const x = dump(a), y = dump(b);
    const changed = PURGE_TABLES.filter((t) => J(dump(base)[t]) !== J(x[t]));
    const bad = PURGE_TABLES.filter((t) => J(x[t]) !== J(y[t]));
    const ok = original === rust && bad.length === 0;
    failed ||= !ok;
    console.log(`${op}: purged ${original} (rust ${rust}); original changed ${changed.length} tables; ${ok ? "match" : `MISMATCH in ${bad.join(", ") || "count"}`}`);
    if (!ok && bad[0]) {
      const i = x[bad[0]].findIndex((r, k) => J(r) !== J(y[bad[0]][k]));
      console.log(bad[0], "row", i, "\n original", J(x[bad[0]][i]), "\n rust    ", J(y[bad[0]][i]));
    }
  }

// pruneEventStore: the same on a second seeded database, under several states of its metadata.
function seedPrune(path) {
  const db = new DatabaseSync(path);
  const ins = (table, row) => {
    const keys = Object.keys(row);
    db.prepare(`INSERT INTO ${table} (${keys.join(",")}) VALUES (${keys.map(() => "?").join(",")})`).run(...Object.values(row));
  };
  let ev = 0;
  const versions = {};
  const seqOf = [];
  const event = (stream, kind, type, payload, version = 2) => {
    versions[stream] = (versions[stream] ?? 0) + 1;
    ins("orchestration_events", { event_id: `p${++ev}`, aggregate_kind: kind, stream_id: stream, stream_version: versions[stream], event_type: type, occurred_at: T0, actor_kind: "user", payload_json: J(payload), metadata_json: "{}", application_event_version: version });
    seqOf.push(ev);
    return ev;
  };
  // Early v1 history, below any prune boundary, for an imported and a not-imported thread.
  for (const id of ["L1", "L2"]) for (let i = 0; i < 3; i++) event(id, "thread", "thread.message-sent", { i }, 1);
  const streams = [["A", "thread"], ["B", "thread"], ["C", "thread"], ["P", "project"]];
  for (let i = 0; i < 90; i++) {
    for (const [id, kind] of streams) {
      if (kind === "project" && i >= 40) continue;
      const n = ev + 1;
      const back = Math.max(1, n - 3 - (i % 5));
      let type = i === 0 && kind === "thread" ? "thread.created" : "thread.metadata-updated", payload = { i };
      if (kind === "project") type = "project.meta-updated";
      else if (i % 17 === 5) { type = "run.updated"; payload = { status: "running" }; }
      else if (i % 17 === 9) { type = "run.updated"; payload = { status: "done" }; }
      else if (i % 11 === 4) { type = "subagent.updated"; payload = { promptSequence: back }; }
      else if (i % 13 === 7) { type = "turn-item.updated"; payload = { promptSequence: back }; }
      else if (i % 13 === 8) { type = "turn-item.updated"; payload = { promptSequence: "text" }; }
      event(id, kind, type, payload);
    }
    // A stream whose head is early and borrows a prompt: its anchor must survive the prune.
    if (i === 30) { const anchor = event("A", "thread", "thread.metadata-updated", { anchor: true }); event("E", "thread", "thread.created", {}); event("E", "thread", "subagent.updated", { promptSequence: anchor }); }
  }
  // Legacy v1 events: one imported thread, one not, and a deleted thread the purge will mark imported.
  for (const id of ["L1", "L2", "D"]) for (let i = 0; i < 5; i++) event(id, "thread", "thread.message-sent", { i }, 1);
  ins("orchestration_v2_projection_threads", { thread_id: "D", project_id: "p", title: "Secret", default_provider: "codex", runtime_mode: "full-access", interaction_mode: "default", created_at: T0, updated_at: T0, deleted_at: T0, payload_json: J({ id: "D", title: "Secret" }) });
  ins("projection_threads", { thread_id: "D", project_id: "p", title: "Secret", created_at: T0, updated_at: T0 });
  event("D", "thread", "thread.created", { title: "Secret" }); event("D", "thread", "thread.metadata-updated", { title: "Secret" }); event("D", "thread", "thread.deleted", { title: "Secret" });
  for (const [id, at] of [["L1", T0], ["L2", null], ["D", null]]) ins("orchestration_v2_legacy_imports", { thread_id: id, source_updated_at: T0, shell_imported_at: T0, transcript_imported_at: at });
  const receipt = (id, aggregate_id, command_type = "legacy", aggregate_kind = "thread") => ins("orchestration_command_receipts", { command_id: id, aggregate_kind, aggregate_id, accepted_at: T0, result_sequence: 1, status: "accepted", command_type });
  receipt("r-l1a", "L1"); receipt("r-l2", "L2"); receipt("r-d", "D"); receipt("r-n1", "L1", "thread.create"); receipt("r-p", "L1", "legacy", "project");
  for (let i = 0; i < 70; i++) receipt(`r-x${i}`, i % 3 === 0 ? "L1" : i % 3 === 1 ? "L2" : "D");
  db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  const head = db.prepare("SELECT MAX(sequence) AS m FROM orchestration_events").get().m;
  db.close();
  return head;
}
const META = (name, last, at) => `INSERT OR REPLACE INTO orchestration_v2_projection_metadata VALUES ('${name}', 2, ${last}, '${at}')`;
const SCENARIOS = (head) => ({
  due: [META("thread-projections", head, T0), META("event-log-prune-mark", Math.floor(head * 0.7), T0)],
  "not due": [META("thread-projections", head, T0), META("event-log-prune-mark", Math.floor(head * 0.7), "2999-01-01T00:00:00.000Z")],
  "no mark": [META("thread-projections", head, T0)],
  "mark past projected": [META("thread-projections", Math.floor(head * 0.3), T0), META("event-log-prune-mark", Math.floor(head * 0.8), T0)],
  "pruned through past mark": [META("thread-projections", head, T0), META("event-log-prune-mark", Math.floor(head * 0.3), T0), META("event-log-pruned-through", Math.floor(head * 0.5), T0)],
  "legacy receipts bounded": [META("thread-projections", head, T0), META("event-log-prune-mark", Math.floor(head * 0.7), T0), META("legacy-receipts-through", 4, T0)],
  "garbage mark": [META("thread-projections", head, T0), META("event-log-prune-mark", Math.floor(head * 0.7), "garbage")],
  "no projection": [META("event-log-prune-mark", Math.floor(head * 0.7), T0)],
});
const PRUNE_TABLES = ["orchestration_events", "orchestration_command_receipts", "orchestration_v2_legacy_imports", "orchestration_v2_projection_metadata", "orchestration_v2_projection_threads", "projection_threads"];
const KEYS = ["deletedEventCount", "deletedReceiptCount", "purgedRowCount", "reclaimableBytes"];
{
  const base = join(dir, "prune-base.sqlite");
  await run(base, "migrate");
  const head = seedPrune(base);
  for (const [name, statements] of Object.entries(SCENARIOS(head))) {
    const a = join(dir, "pa.sqlite"), b = join(dir, "pb.sqlite"), out = join(dir, "p.json");
    copyFileSync(base, a); copyFileSync(base, b);
    for (const path of [a, b]) { const db = new DatabaseSync(path); for (const sql of statements) db.exec(sql); db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); db.close(); }
    const original = await run(a, "@prune");
    cargo({ T3_MAINT_DB: b, T3_MAINT_OP: "@prune", T3_MAINT_OUT: out });
    const rust = JSON.parse(readFileSync(out, "utf8"));
    const x = dump(a, PRUNE_TABLES), y = dump(b, PRUNE_TABLES);
    const bad = PRUNE_TABLES.filter((t) => J(x[t]) !== J(y[t]));
    const sameSummary = KEYS.every((k) => original[k] === rust[k]);
    const ok = sameSummary && bad.length === 0;
    failed ||= !ok;
    console.log(`prune (${name}): ${KEYS.map((k) => `${original[k]}`).join("/")} events/receipts/purged/bytes${sameSummary ? "" : ` (rust ${KEYS.map((k) => rust[k]).join("/")})`}; ${ok ? "match" : `MISMATCH in ${bad.join(", ") || "summary"}`}`);
    if (bad[0]) { const i = x[bad[0]].findIndex((r, k) => J(r) !== J(y[bad[0]][k])); console.log(bad[0], "row", i, "\n original", J(x[bad[0]][i]), "\n rust    ", J(y[bad[0]][i])); }
  }
}
} finally {
  if (!process.env.T3_MAINT_KEEP) rmSync(dir, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
