// Differential check of app/src/commit_command.rs: sampled thread commands (events and effects) run
// through the original EventSink.commitCommand and through Rust on copies of one migrated database;
// events, receipts, projection rows, turn item positions, the projected marker and the effect outbox
// must match afterwards (the wall-clock columns aside).
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-commit-command.mjs
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Arbitrary, Contracts as C, Effect, Schema } from "../../packages/contracts/src/schemaDescriptionEntry.ts";
import { run } from "../../apps/server/src/orchestration-v2/commitCommandOracle.ts";

const COUNT = Number(process.env.T3_EVENTS_COUNT ?? 2500);
const manifest = join(import.meta.dirname, "../app/Cargo.toml");
const cargo = (test, env) => execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", manifest, test, "--", "--ignored", "--nocapture"], { stdio: "inherit", env: { ...process.env, ...env } });
const dir = mkdtempSync(join(tmpdir(), "t3-commit-command-"));
const T0 = "2026-06-01T00:00:00.000Z";

const encode = Schema.encodeSync(C.OrchestrationV2DomainEventJson);
const values = Effect.runSync(Arbitrary.sampleEffect(Arbitrary.schema(C.OrchestrationV2DomainEvent), { count: COUNT, seed: 4242 }));
const lone = (e) => /\\ud[89a-f][0-9a-f]{2}/i.test(JSON.stringify(e));
const threads = ["thread-a", "thread-b", "thread-c"];
const WANT = ["run.created", "run.updated", "message.updated", "turn-item.updated", "node.updated", "thread.created", "thread.metadata-updated", "thread.renamed", "thread.archived"];
const events = [];
for (const [i, value] of values.entries()) {
  let e;
  try { e = JSON.parse(JSON.stringify(encode(value))); } catch { continue; }
  if (!WANT.includes(e.type) || lone(e) || !e.payload) continue;
  const thread = threads[i % threads.length];
  e.threadId = thread;
  if (e.type.startsWith("run.")) {
    const run = `run-${i % 4}`;
    if ("runId" in e.payload) e.payload.runId = run; else e.payload.id = run;
    if ("threadId" in e.payload) e.payload.threadId = thread;
    if ("ordinal" in e.payload) e.payload.ordinal = (i % 4) + 1;
  } else if (e.type === "turn-item.updated") {
    // A few shared items and runs, so positions are looked up, kept, moved and re-ranged.
    e.payload.id = `item-${i % 9}`; e.payload.threadId = thread; e.payload.runId = i % 5 === 0 ? null : `run-${i % 4}`;
    e.payload.status = i % 3 === 0 ? "pending" : e.payload.status; e.payload.ordinal = (i * 7) % 5;
    if (e.payload.type === "dynamic_tool") e.payload.toolName = "other";
  } else if (e.payload && typeof e.payload === "object") e.payload.id = e.type === "thread.created" || e.type.startsWith("thread.") ? thread : `${e.type.split(/[.-]/)[0]}-${i % 6}`;
  if (e.type === "message.updated" && e.payload.threadId !== undefined) e.payload.threadId = thread;
  if (e.type === "node.updated") e.payload.threadId = thread;
  if (e.type === "thread.created" && i % 2 === 0) e.payload.forkedFrom = { type: "run", threadId: threads[(i + 1) % 3], runId: "run-0" };
  events.push(JSON.parse(JSON.stringify(e), (_, v) => (typeof v === "string" && /^[+-]\d{6}-/.test(v) ? T0 : v)));
}
writeFileSync(join(dir, "events.json"), JSON.stringify(events));
cargo("projection_supported_events", { T3_PROJ_IN: join(dir, "events.json"), T3_PROJ_OUT: join(dir, "keep.json") });
const keep = new Set(JSON.parse(readFileSync(join(dir, "keep.json"), "utf8")));
const usable = events.filter((_, i) => keep.has(i));

const REQUESTS = [{ type: "terminal.cleanup" }, { type: "provider-turn.start", runId: "run-1" }, { type: "thread-content.purge" }, { type: "delegated-tasks.stop", reason: "r" }, { type: "checkpoint.capture", runId: "run-2", scopeId: "scope-1" }];
const steps = [];
let n = 0;
for (let i = 0; i < usable.length; i += 1 + (i % 3)) {
  const group = usable.slice(i, i + 1 + (i % 3)).filter((e) => e.threadId === usable[i].threadId);
  const id = `cmd-${++n}`;
  const thread = group[0].threadId;
  const effects = n % 3 === 0 ? [{ id: `fx-${n}-a`, commandId: id, threadId: thread, request: REQUESTS[n % REQUESTS.length] }, { id: `fx-${n}-b`, commandId: id, threadId: thread, request: REQUESTS[(n + 2) % REQUESTS.length], availableAt: "2026-07-01T00:00:00.000Z" }] : [];
  const step = { commandId: id, threadId: thread, commandType: group.some((e) => e.type === "thread.created" && e.payload.forkedFrom) ? "thread.fork" : n % 4 === 0 ? "thread.rename" : "run.start", acceptedAt: `2026-06-01T00:00:${String(n % 60).padStart(2, "0")}.000Z`, events: group, effects, now: T0 };
  if (n % 5 === 0) step.cancel = { effectTypes: ["terminal.cleanup", "thread-content.purge"], reason: "superseded" };
  steps.push(step);
  if (n % 11 === 0) steps.push({ ...step, effects: [], cancel: undefined }); // a retry: first receipt stands
}
// A Stop that changes nothing: effects only; and a command with neither.
steps.push({ commandId: "cmd-stop", threadId: "thread-a", commandType: "thread.stop", acceptedAt: T0, events: [], effects: [{ id: "fx-stop", commandId: "cmd-stop", threadId: "thread-a", request: { type: "delegated-tasks.stop" } }], now: T0 });
steps.push({ commandId: "cmd-none", threadId: "thread-a", commandType: "thread.stop", acceptedAt: T0, events: [], effects: [], now: T0 });

// A turn item first written while its run is unknown, then with the run known: it moves into the run's range.
const item = usable.find((e) => e.type === "turn-item.updated" && e.payload.type !== "dynamic_tool"), runCreated = usable.find((e) => e.type === "run.created");
if (item && runCreated) {
  const at = (e, id, thread, extra = {}) => ({ ...e, id, threadId: thread, payload: { ...e.payload, threadId: thread, ...extra } });
  const mv = { id: "item-move", runId: "run-late", status: "running", ordinal: 0 };
  steps.push({ commandId: "cmd-late-1", threadId: "thread-b", commandType: "run.start", acceptedAt: T0, events: [at(item, "ev-late-1", "thread-b", mv)], effects: [], now: T0 });
  steps.push({ commandId: "cmd-late-2", threadId: "thread-b", commandType: "run.start", acceptedAt: T0, events: [at(runCreated, "ev-late-2", "thread-b", { id: "run-late", ordinal: 77 }), at(item, "ev-late-3", "thread-b", mv)], effects: [], now: T0 });
  steps.push({ commandId: "cmd-late-3", threadId: "thread-b", commandType: "run.start", acceptedAt: T0, events: [at(item, "ev-late-4", "thread-b", { ...mv, status: "completed" })], effects: [], now: T0 });
// A second item in the run, then the first again: it keeps its place inside the run's range.
  steps.push({ commandId: "cmd-late-4", threadId: "thread-b", commandType: "run.start", acceptedAt: T0, events: [at(item, "ev-late-5", "thread-b", { ...mv, id: "item-move-2" })], effects: [], now: T0 });
  steps.push({ commandId: "cmd-late-5", threadId: "thread-b", commandType: "run.start", acceptedAt: T0, events: [at(item, "ev-late-6", "thread-b", { ...mv, status: "failed" })], effects: [], now: T0 });
}
// An effect id used twice: the first row stands, even once cancelled.
const fx = (id, command) => ({ id, commandId: command, threadId: "thread-a", request: { type: "terminal.cleanup" } });
steps.push({ commandId: "cmd-fx-1", threadId: "thread-a", commandType: "thread.stop", acceptedAt: T0, events: [], effects: [fx("fx-dup", "cmd-fx-1")], cancel: { effectTypes: ["terminal.cleanup"], reason: "again" }, now: T0 });
steps.push({ commandId: "cmd-fx-2", threadId: "thread-a", commandType: "thread.stop", acceptedAt: T0, events: [], effects: [fx("fx-dup", "cmd-fx-2")], now: T0 });
const original = join(dir, "original.sqlite"), copy = join(dir, "rust.sqlite");
await run(original, []);
{
  // Rows a worker would have claimed or settled: only the pending and running ones may be cancelled.
  const db = new DatabaseSync(original);
  const row = (id, status) => db.prepare("INSERT INTO orchestration_v2_effect_outbox (effect_id, command_id, thread_id, effect_type, payload_json, status, attempt_count, available_at, created_at, updated_at) VALUES (?, 'seed', 'thread-b', 'terminal.cleanup', '{\"type\":\"terminal.cleanup\"}', ?, 0, ?, ?, ?)").run(id, status, T0, T0, T0);
  row("seed-running", "running"); row("seed-succeeded", "succeeded"); row("seed-pending", "pending");
  db.close();
}
copyFileSync(original, copy);
const fresh = join(dir, "fresh.sqlite");
copyFileSync(original, fresh);
const stepsFile = join(dir, "steps.json"), out = join(dir, "rust.json");
writeFileSync(stepsFile, JSON.stringify(steps));
const rustRun = (db) => { cargo("commit_command_steps", { T3_COMMIT_DB: db, T3_COMMIT_STEPS: stepsFile, T3_COMMIT_OUT: out }); return JSON.parse(readFileSync(out, "utf8")); };
// Pass 1 on a scratch copy: a step Rust declines (not an error the original also raises) leaves the set.
const probe = rustRun(fresh);
const declined = steps.filter((_, i) => probe[i].error === "decode");
const kept = steps.filter((_, i) => probe[i].error !== "decode");
writeFileSync(stepsFile, JSON.stringify(kept));

const theirs = await run(original, kept);
const mine = rustRun(copy);

const sortKeys = (v) => Array.isArray(v) ? v.map(sortKeys) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sortKeys(v[k])])) : v;
const norm = (v) => { if (typeof v !== "string" || !/^[[{]/.test(v)) return v; try { return sortKeys(JSON.parse(v)); } catch { return v; } };
const WALL = new Set(["created_at", "updated_at", "completed_at", "available_at"]);
const dump = (path) => {
  const db = new DatabaseSync(path, { readOnly: true });
  const tables = db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts%' AND name NOT LIKE '%migrations%' ORDER BY name").all().map((r) => r.name);
  const result = {};
  for (const t of tables) {
    const isOutbox = t === "orchestration_v2_effect_outbox", isMeta = t === "orchestration_v2_projection_metadata";
    const rows = (() => { const q = db.prepare(`SELECT * FROM ${t}`); q.setReadBigInts(true); return q.all(); })().map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => !(isOutbox && WALL.has(k)) && !(isMeta && k === "updated_at")).map(([k, v]) => [k, typeof v === "bigint" ? String(v) : norm(v)])));
    rows.sort((a, b) => JSON.stringify(a) < JSON.stringify(b) ? -1 : 1);
    if (rows.length) result[t] = rows;
  }
  return result;
};
let bad = 0;
const J = JSON.stringify;
const pairs = theirs.map((t, i) => [t, mine[i], kept[i]]);
const drift = pairs.filter(([t, m]) => (t.error ? true : false) !== (m.error ? true : false) || (!t.error && J(sortKeys({ ...t, receipt: t.receipt })) !== J(sortKeys(m))));
if (drift.length) { bad++; console.log(drift[0][0].cause ?? "", `results DIFFER in ${drift.length} of ${pairs.length}; first:\n  original ${J(drift[0][0])}\n  rust     ${J(drift[0][1])}\n  command  ${J(drift[0][2]).slice(0, 400)}`); } else console.log(`results: ${pairs.length} steps match (${theirs.filter((t) => t.error).length} errored on both, ${theirs.filter((t) => t.committed === false && !t.error).length} not committed)`);
const [a, b] = [dump(original), dump(copy)];
for (const t of new Set([...Object.keys(a), ...Object.keys(b)])) {
  if (J(a[t]) === J(b[t])) { if (process.env.T3_VERBOSE) console.log(`${t}: ${a[t].length} match`); continue; }
  bad++;
  const x = a[t] ?? [], y = b[t] ?? [];
  const k = Math.max(0, x.findIndex((r, i) => J(r) !== J(y[i])));
  console.log(`${t}: DIFFER (original ${x.length} rows, rust ${y.length}) at ${k}\n  original ${J(x[k] ?? null).slice(0, 500)}\n  rust     ${J(y[k] ?? null).slice(0, 500)}`);
}
console.log("late", J(theirs.slice(-5).map((t) => t.error ? t.cause?.slice(300, 900) : t.committed)));
console.log(`${steps.length} steps, ${declined.length} declined by Rust's schema, ${kept.length} compared; tables with rows: ${Object.keys(a).length}; ${theirs.filter((t) => t.cancelled > 0).length} cancelled effects, ${(a.orchestration_v2_effect_outbox ?? []).length} outbox rows, ${(a.orchestration_v2_turn_item_positions ?? []).length} positions`);
process.exit(bad ? 1 : 0);
