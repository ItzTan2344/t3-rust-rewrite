// Differential check of app/src/event_store.rs: the original OrchestrationEventStore and the Rust
// one append the same sampled domain events (some repeated, to exercise the subagent prompt
// anchors) to fresh databases, and every row of the log must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-event-store.mjs
// Needs the scaffold file apps/server/src/persistence/eventStoreOracle.ts (rust/scaffold).
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Arbitrary, Contracts as C, Effect, Schema } from "../../packages/contracts/src/schemaDescriptionEntry.ts";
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
  writeFileSync(join(dir, "events.json"), JSON.stringify(events));
  cargo("supported_events", { T3_EVENTS_IN: join(dir, "events.json"), T3_EVENTS_OUT: join(dir, "keep.json") });
  const keep = new Set(JSON.parse(readFileSync(join(dir, "keep.json"), "utf8")));
  const batches = events.filter((_, i) => keep.has(i)).map((e, i) => ({ ...(i % 2 === 0 ? { commandId: `command-${i}` } : {}), events: [e] }));
  console.log(`${events.length} events sampled, ${batches.length} supported by Rust, ${events.length - batches.length} left to the original`);
  const original = await appendAll(join(dir, "original.sqlite"), batches);
  const accepted = original.accepted.map((i) => batches[i]);
  console.log(`${accepted.length} batches accepted by the original, ${original.rows.length} rows`);
  console.log(`${original.rows.filter((r) => String(r.payload_json).includes("promptSequence")).length} rows store a prompt anchor`);
  const rows = original.rows.map((r) => Object.fromEntries(Object.entries(r)));
  writeFileSync(join(dir, "oracle.json"), JSON.stringify({ batches: accepted, rows }));
  cargo("event_store_matches_original", { T3_EVENTS_ORACLE: join(dir, "oracle.json") });
} finally {
  if (!process.env.T3_EVENTS_KEEP) rmSync(dir, { recursive: true, force: true });
}
