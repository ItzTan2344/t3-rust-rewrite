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

const TABLES = ["orchestration_events", "orchestration_v2_projection_threads", "projection_threads", "orchestration_v2_effect_outbox", "orchestration_v2_legacy_imports", "orchestration_v2_projection_turn_items", "orchestration_v2_projection_messages", "orchestration_v2_turn_item_positions", "projection_thread_messages", "orchestration_v2_projection_runs", "orchestration_v2_projection_nodes", "orchestration_v2_projection_plans", "orchestration_v2_projection_runtime_requests", "orchestration_v2_projection_context_handoffs", "mcp_app_model_context", "orchestration_v2_projection_subagents", "orchestration_v2_projection_context_transfers"];
function dump(path) {
  const db = new DatabaseSync(path, { readOnly: true });
  const out = {};
  // The purge stamps the import with the time it ran: mask it.
  for (const t of TABLES) out[t] = db.prepare(`SELECT * FROM ${t} ORDER BY rowid`).all().map((r) => ({ ...r, ...(r.transcript_imported_at && r.transcript_imported_at > "2026" ? { transcript_imported_at: "<now>" } : {}) }));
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
    const changed = TABLES.filter((t) => J(dump(base)[t]) !== J(x[t]));
    const bad = TABLES.filter((t) => J(x[t]) !== J(y[t]));
    const ok = original === rust && bad.length === 0;
    failed ||= !ok;
    console.log(`${op}: purged ${original} (rust ${rust}); original changed ${changed.length} tables; ${ok ? "match" : `MISMATCH in ${bad.join(", ") || "count"}`}`);
    if (!ok && bad[0]) {
      const i = x[bad[0]].findIndex((r, k) => J(r) !== J(y[bad[0]][k]));
      console.log(bad[0], "row", i, "\n original", J(x[bad[0]][i]), "\n rust    ", J(y[bad[0]][i]));
    }
  }
} finally {
  if (!process.env.T3_MAINT_KEEP) rmSync(dir, { recursive: true, force: true });
}
process.exit(failed ? 1 : 0);
