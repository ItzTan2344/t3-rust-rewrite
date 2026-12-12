// Differential check of app/src/event_store.rs: the original OrchestrationEventStore and the Rust
// one append the same sampled domain events (some repeated, to exercise the subagent prompt
// anchors) to fresh databases, and every row of the log must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-event-store.mjs
// Needs the scaffold file apps/server/src/persistence/eventStoreOracle.ts (rust/scripts/oracle-src).
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { ApplicationProjectEvent, Arbitrary, Contracts as C, Effect, Schema } from "../../packages/contracts/src/schemaDescriptionEntry.ts";
import { appendAll } from "../../apps/server/src/persistence/eventStoreOracle.ts";

const COUNT = Number(process.env.T3_EVENTS_COUNT ?? 300);
const manifest = join(import.meta.dirname, "../app/Cargo.toml");
const cargo = (test, env) =>
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", manifest, test, "--", "--ignored", "--nocapture"], {
    stdio: "inherit",
    env: { ...process.env, ...env },
  });
const dir = mkdtempSync(join(tmpdir(), "t3-event-store-check-"));
try {
  const encode = Schema.encodeSync(C.OrchestrationV2DomainEventJson);
  const values = Effect.runSync(Arbitrary.sampleEffect(Arbitrary.schema(C.OrchestrationV2DomainEvent), { count: COUNT, seed: 4242 }));
  const threads = ["thread-a", "thread-b", "thread-c"];
  const events = [];
  const seen = new Set();
  // JSON.stringify writes a lone surrogate as an escape, which serde_json refuses.
  const lone = (e) => /\\ud[89a-f][0-9a-f]{2}/i.test(JSON.stringify(e));
  const push = (e) => {
    if (seen.has(e.id) || lone(e)) return;
    seen.add(e.id);
    events.push(e);
  };
  for (const [i, value] of values.entries()) {
    let encoded;
    try {
      encoded = JSON.parse(JSON.stringify(encode(value)));
    } catch {
      continue;
    }
    // A few shared threads, so stream versions climb.
    encoded.threadId = threads[i % threads.length];
    push(encoded);
    // The same subagent progress again under new event ids: the prompt becomes an anchor reference.
    const sub = encoded.type === "subagent.updated" || (encoded.type === "turn-item.updated" && encoded.payload?.type === "subagent");
    if (sub) for (let k = 1; k <= 3; k++) push({ ...encoded, id: `${encoded.id}-again-${k}` });
  }
  // Project events: a few shared streams, so their versions climb too.
  const encodeProject = Schema.encodeSync(ApplicationProjectEvent);
  const projects = Effect.runSync(Arbitrary.sampleEffect(Arbitrary.schema(ApplicationProjectEvent), { count: Math.ceil(COUNT / 3), seed: 777 }));
  const projectEvents = [];
  for (const [i, value] of projects.entries()) {
    let encoded;
    try {
      encoded = JSON.parse(JSON.stringify(encodeProject(value)));
    } catch {
      continue;
    }
    encoded.aggregateId = `project-${i % 3}`;
    if (lone(encoded) || seen.has(encoded.eventId)) continue;
    seen.add(encoded.eventId);
    projectEvents.push(encoded);
  }
  const all = [...events.map((event) => ({ kind: "thread", event })), ...projectEvents.map((event) => ({ kind: "project", event }))];
  // Interleave the two kinds, deterministically.
  all.sort((a, b) => (JSON.stringify(a.event).length % 7) - (JSON.stringify(b.event).length % 7));
  writeFileSync(join(dir, "events.json"), JSON.stringify(all));
  cargo("event_store::tests::supported_events", { T3_EVENTS_IN: join(dir, "events.json"), T3_EVENTS_OUT: join(dir, "keep.json") });
  const keep = new Set(JSON.parse(readFileSync(join(dir, "keep.json"), "utf8")));
  const batches = all
    .filter((_, i) => keep.has(i))
    .map((e, i) => (e.kind === "project" ? { project: e.event } : { ...(i % 2 === 0 ? { commandId: `command-${i}` } : {}), events: [e.event] }));
  console.log(`${all.length} events sampled, ${batches.length} supported by Rust, ${all.length - batches.length} left to the original`);
  // Queries need to know what is in the log: first pass with none, to learn the accepted batches.
  const first = await appendAll(join(dir, "first.sqlite"), batches);
  const accepted = first.accepted.map((i) => batches[i]);
  const n = accepted.length;
  const lo = Math.floor(n / 3), hi = Math.floor((2 * n) / 3);
  const someType = accepted.find((b) => b.events)?.events[0].type;
  const someCommand = accepted.find((b) => b.commandId)?.commandId;
  const queries = [
    { read: "agent" }, { read: "agent", after: lo, through: hi }, { read: "agent", thread: "thread-a" },
    { read: "agent", command: someCommand }, { read: "agent", eventType: someType }, { read: "agent", after: lo, limit: 7 },
    { read: "agent", limit: 0 }, { read: "agent", thread: "thread-b", after: 2, through: n, limit: 3 },
    { read: "application" }, { read: "application", after: lo, through: hi }, { read: "application", after: hi },
    { scalar: "latestAgent" }, { scalar: "latestAgent", thread: "thread-b" }, { scalar: "latestAgent", thread: "nobody" },
    { scalar: "latestApplication" }, { scalar: "pruned" },
    { scalar: "agentStats", thread: "thread-a", after: 0, through: n, maxEvents: 5 },
    { scalar: "agentStats", thread: "thread-a", after: lo, through: hi, maxEvents: 1000 },
    { scalar: "agentStats", thread: "thread-c", after: 0, through: n, maxEvents: 0.5 },
    { scalar: "stats", after: 0, through: n }, { scalar: "stats", after: lo, through: hi },
  ];
  const prunedThrough = 3;
  // Receipts: new, repeated (insert refused), upserted over, a project one, rejected with an error, and a miss.
  const receipt = (id, extra = {}) => ({ commandId: id, aggregateKind: "thread", aggregateId: "thread-a", commandType: "thread.create", acceptedAt: "2026-01-02T03:04:05.678Z", resultSequence: 7, status: "accepted", error: null, ...extra });
  const receiptOps = [
    { op: "insert", receipt: receipt("r1") }, { op: "insert", receipt: receipt("r1", { resultSequence: 99, status: "rejected", error: "late" }) },
    { op: "get", commandId: "r1" }, { op: "upsert", receipt: receipt("r1", { resultSequence: 12, status: "rejected", error: "boom", aggregateKind: "project", aggregateId: "project-1", commandType: "project.update", acceptedAt: "2026-02-02T00:00:00.000Z" }) },
    { op: "get", commandId: "r1" }, { op: "upsert", receipt: receipt("r2") }, { op: "insert", receipt: receipt("r3", { aggregateKind: "project", aggregateId: "project-2", error: "x" }) },
    { op: "get", commandId: "r3" }, { op: "get", commandId: "missing" },
  ];
  const original = await appendAll(join(dir, "original.sqlite"), accepted, queries, prunedThrough, receiptOps);
  console.log(`${n} batches accepted by the original, ${original.rows.length} rows, ${original.rows.filter((r) => String(r.payload_json).includes("promptSequence")).length} prompt anchors, ${original.rows.filter((r) => r.aggregate_kind === "project").length} project events`);
  writeFileSync(join(dir, "oracle.json"), JSON.stringify({ batches: accepted, rows: original.rows.map((r) => Object.fromEntries(Object.entries(r))), queries, answers: original.answers, prunedThrough, receiptOps, receiptAnswers: original.receiptAnswers, receiptRows: original.receiptRows }));
  cargo("event_store_matches_original", { T3_EVENTS_ORACLE: join(dir, "oracle.json") });
} finally {
  if (!process.env.T3_EVENTS_KEEP) rmSync(dir, { recursive: true, force: true });
}
