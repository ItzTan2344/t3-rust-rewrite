// Differential check of app/src/projection_writer.rs: the original ProjectionStore.apply and the
// Rust one apply the same sampled domain events to fresh databases, and the tables must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-projection-writer.mjs
// Needs the scaffold file apps/server/src/orchestration-v2/projectionWriterOracle.ts (rust/scripts/oracle-src).
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Arbitrary, Contracts as C, Effect, Schema } from "../../packages/contracts/src/schemaDescriptionEntry.ts";
import { applyAll } from "../../apps/server/src/orchestration-v2/projectionWriterOracle.ts";

const ROW_TYPES = [
  "node.updated", "subagent.updated", "message.updated", "turn-item.updated", "provider-session.attached", "provider-session.updated",
  "provider-session.detached", "provider-thread.updated", "provider-turn.updated", "runtime-request.updated", "plan.updated",
  "checkpoint-scope.created", "checkpoint.captured", "checkpoint.rollback-requested", "context-handoff.updated",
  "context-transfer.created", "context-transfer.updated",
];
const COUNT = Number(process.env.T3_EVENTS_COUNT ?? 3000);
const manifest = join(import.meta.dirname, "../app/Cargo.toml");
const cargo = (test, env) =>
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", manifest, test, "--", "--ignored", "--nocapture"], { stdio: "inherit", env: { ...process.env, ...env } });
const dir = mkdtempSync(join(tmpdir(), "t3-projection-writer-check-"));
try {
  const encode = Schema.encodeSync(C.OrchestrationV2DomainEventJson);
  const values = Effect.runSync(Arbitrary.sampleEffect(Arbitrary.schema(C.OrchestrationV2DomainEvent), { count: COUNT, seed: 99 }));
  const lone = (e) => /\\ud[89a-f][0-9a-f]{2}/i.test(JSON.stringify(e));
  const threads = ["thread-a", "thread-b", "thread-c", "thread-d"];
  const events = [];
  let lastField;
  for (const [i, value] of values.entries()) {
    let encoded;
    try {
      encoded = JSON.parse(JSON.stringify(encode(value)));
    } catch {
      continue;
    }
    const isRun = encoded.type.startsWith("run.");
    const isRow = ROW_TYPES.includes(encoded.type) || encoded.type.startsWith("run-attempt.");
    if (!(encoded.type.startsWith("thread.") || isRun || isRow) || lone(encoded)) continue;
    // A few shared threads, so upserts overwrite; the row key is the payload id. A run belongs to
    // the thread with its number, so a later event for it finds the same row.
    const id = threads[i % threads.length];
    encoded.threadId = id;
    if (isRow && encoded.payload) {
      // A few shared rows per thread, so upserts overwrite; the thread columns agree with the event's.
      encoded.payload.id = `${encoded.type.split(/[.-]/)[0]}-${i % 8}`;
      // Half the detaches name a session bound to another thread, which must stay bound.
      if (encoded.type === "provider-session.detached") encoded.payload.providerSessionId = `provider-${(i + (i % 3 === 0 ? 1 : 0)) % 8}`;
      if (encoded.type === "provider-turn.updated") {
        // Token usage on some writes of a row and not on others: the row keeps what it had.
        if ((i >> 3) % 2 === 0) encoded.payload.tokenUsage = { usedTokens: i, updatedAt: "2026-05-06T07:08:09.000Z" };
        else delete encoded.payload.tokenUsage;
      }
      if (encoded.type === "provider-thread.updated") {
        // Half point at a real app thread (so its row is rewritten); tasks with and without a run,
        // some already known from an earlier write of the same row.
        encoded.payload.appThreadId = i % 4 === 3 ? null : id;
        if (i % 8 < 4) encoded.payload.status = "idle";
        // A queued placeholder (not loaded, no first run, no native ref, no session) must not become the active thread.
        if (i % 8 === 5) Object.assign(encoded.payload, { status: "not_loaded", firstRunOrdinal: null, nativeThreadRef: null, providerSessionId: null });
        const task = (n, run) => ({ kind: "command", taskId: `task-${n}`, ...(run === undefined ? {} : { runId: run }) });
        encoded.payload.pendingBackgroundTasks = [task(i % 3, undefined), task(3 + (i >> 3) % 2, (i >> 3) % 3 === 0 ? "run-9" : undefined), task(7, "run-5")];
        if ((i >> 3) % 2 === 0) encoded.runId = `run-${i % 4}`;
        else delete encoded.runId;
      }
      if (encoded.type === "subagent.updated") {
        // Delivery recorded on some writes, absent on others: the row keeps what it had.
        // A row is rewritten every eighth sample, so the choice follows the row's turn, not the parity of i.
        if ((i >> 3) % 2 === 0) encoded.payload.completionDelivery = { state: ["delivered", "acknowledged", "disposed"][(i >> 3) % 3], observedByRunId: null };
        else delete encoded.payload.completionDelivery;
      }
      if (encoded.type === "message.updated") {
        // Links whose labels hold escapes read differently; the rest read as stored.
        const texts = ["see [\\_\\_init\\_\\_.py](src/a.py) now", "![img \\*x\\*](<a b.png> \"t\") and [plain](u)", "[a &#91;b&#93;](x 'title') [c](d)", "no links here", "[open](a (b) c", ""];
        if (i % 3 !== 1) encoded.payload.text = texts[i % texts.length];
      }
      if (encoded.type === "turn-item.updated" && encoded.payload.type === "dynamic_tool") {
        // The inline-output test: a marker anywhere, a tool name alone, a name that never matches.
        encoded.payload.toolName = ["other", "plain", "other"][i % 3];
        encoded.payload.output = i % 2 === 0 ? { note: "has sentMessage in it" } : { note: "nothing" };
        if (i % 2 === 1 && i % 3 !== 0) encoded.payload.viewedImagePath = "/p.png";
      } else if (encoded.type === "turn-item.updated" && typeof encoded.payload.text === "string") {
        // The marker in an item that is not a dynamic tool must not count.
        encoded.payload.text = "sentMessage htmlRender";
      }
      // A node row takes its thread from the payload, an attempt row from the event: only the node agrees.
      if (encoded.type === "node.updated") encoded.payload.threadId = id;
    } else if (isRun && encoded.payload) {
      const runId = `run-${i % threads.length}`;
      if ("runId" in encoded.payload) encoded.payload.runId = runId;
      else encoded.payload.id = runId;
      if ("threadId" in encoded.payload) encoded.payload.threadId = id;
    } else if (encoded.payload && typeof encoded.payload === "object") encoded.payload.id = id;
    // Pull request links: stored threads carry a few, the link update names one of them under another
    // spelling of the same key (case, escapes, the hosts that rewrite a key) or a different one.
    const LINK_KEYS = [
      ["github.com", "Owner/Repo", 1, "https://github.com/owner/repo/pull/1"], ["GitHub.com ", " owner/repo ", 1, "not a url"],
      ["github.com", "o%2Fx/R%C3%84", 2, "https://github.com/o/x/pull/2"], ["gitlab.com", "g/r", 3, "x"],
      ["altssh.gitlab.com", "g/r", 3, "x"], ["dev.azure.com", "org/proj/_git/repo", 4, "x"], ["org.visualstudio.com", "defaultcollection/proj/_git/repo", 4, "x"],
      ["ssh.bitbucket.org", "w/r", 5, "x"], ["bitbucket.org", "w/r", 5, "x"], ["source.tanstack.com", "@tan/stack.private", 6, "x"], ["source.tanstack.com", "tan/stack", 6, "x"],
      // Spellings of one repository that only the path rules equate, and one repository under another number.
      ["github.com", "owner/r\u00e4", 8, "x"], ["github.com", "owner/R%C3%84", 8, "x"], ["github.com", "w/a%20(b)", 9, "x"],
      ["github.com", "w/a (b)", 9, "x"], ["github.com", "w/a%20%28b%29", 9, "x"], ["github.com", "owner/repo", 7, "x"],
    ];
    const link = (n, extra = {}) => {
      const [host, repository, number, url] = LINK_KEYS[n % LINK_KEYS.length];
      return { host, repository, number, url, source: "manual", linkedAt: "2026-01-01T00:00:00.000Z", snapshot: null, stack: null, ...extra };
    };
    if (encoded.type === "thread.pull-request-link-updated" && encoded.payload) {
      encoded.payload = link(i, { source: "agent", linkedAt: `2026-02-0${1 + (i % 9)}T00:00:00.000Z` });
    } else if (encoded.type.startsWith("thread.") && encoded.type !== "thread.visit-recorded" && encoded.payload && i % 3 !== 0) {
      encoded.payload.pullRequests = [link(i), link(i + 1), link(i + 2, { source: "created" }), link(i + 5)];
      delete encoded.payload.linkedPullRequest;
    }
    // Absent, as stored events and the original's visits carry it (an own `undefined` key decodes to null).
    if (encoded.type === "thread.visit-recorded" && encoded.payload && i % 2 === 0) delete encoded.payload.opens;
    // Reach the settle-script queue and the fork lookup, which arbitrary values rarely do.
    if (encoded.type === "thread.settled" && encoded.payload) {
      encoded.payload.settledOverride = "settled";
      encoded.payload.settledAt ??= "2026-03-04T05:06:07.000Z";
      encoded.payload.worktreePath ??= "/work/tree";
      if (i % 8 === 0) encoded.payload.settledAt = "2026-03-04T05:06:07.000Z";
    }
    if (encoded.type === "thread.created" && encoded.payload && i % 2 === 0)
      encoded.payload.forkedFrom = { type: "run", threadId: "thread-b", runId: "run-x" };
    events.push(encoded);
    if (isRun && encoded.payload && encoded.type.startsWith("run.") && "ordinal" in encoded.payload && i % 2 === 0) {
      // Fields arbitrary values rarely carry, so the keep-what-was-recorded paths run.
      encoded.payload.explicitQueue = true;
      encoded.payload.restartCancelledBackgroundWork = [];
      encoded.payload.delegatedCompletion = { disposition: "open", nextGeneration: 1, delivery: null };
    }
    if (isRun && encoded.payload) {
      // A lifecycle write that leaves out what another event recorded must not erase it.
      const kept = ["delegatedCompletion", "restartCancelledBackgroundWork", "explicitQueue", "output"];
      if (encoded.type.startsWith("run.updated") && kept.some((k) => k in encoded.payload)) {
        const bare = { ...encoded.payload };
        for (const k of kept) delete bare[k];
        events.push({ ...encoded, id: `${encoded.id}-bare`, payload: bare });
      }
      // The same field write aimed at another thread's run id must change nothing.
      if ("runId" in encoded.payload && lastField !== undefined)
        events.push({ ...encoded, id: `${encoded.id}-wrong`, threadId: threads[(i + 1) % threads.length], payload: { ...lastField, runId: encoded.payload.runId } });
      if ("runId" in encoded.payload) lastField = encoded.payload;
    }
    // The row takes another settledAt through a plain update, then that settlement is emitted: the
    // queue still holds the first one, and the guard must keep it (the row already shows the second).
    if (encoded.type === "thread.settled" && encoded.payload) {
      const later = { ...encoded.payload, settledAt: "2027-01-01T00:00:00.000Z" };
      events.push({ ...encoded, type: "thread.metadata-updated", id: `${encoded.id}-meta`, payload: later });
      events.push({ ...encoded, id: `${encoded.id}-again`, payload: later });
    }
  }
  writeFileSync(join(dir, "events.json"), JSON.stringify(events));
  cargo("projection_supported_events", { T3_PROJ_IN: join(dir, "events.json"), T3_PROJ_OUT: join(dir, "keep.json") });
  const keep = new Set(JSON.parse(readFileSync(join(dir, "keep.json"), "utf8")));
  const candidates = events.filter((_, i) => keep.has(i));
  const original = await applyAll(join(dir, "original.sqlite"), candidates);
  const accepted = original.accepted.map((i) => candidates[i]);
  const kinds = new Set(accepted.map((e) => e.type));
  if (process.env.T3_KINDS) console.log(`turns with usage ${accepted.filter((e) => e.type === "provider-turn.updated" && e.payload.tokenUsage).length}, placeholder threads ${accepted.filter((e) => e.type === "provider-thread.updated" && e.payload.status === "not_loaded").length}`, [...kinds].map((k) => `${k}:${accepted.filter((e) => e.type === k).length}`).join(" "));
  console.log([...kinds].filter((k) => k.startsWith("run.")).map((k) => `${k} x${accepted.filter((e) => e.type === k).length}`).join(", "));
  console.log(`${events.length} events sampled, ${candidates.length} supported by Rust, ${accepted.length} accepted by the original (${kinds.size} types), ${original.tables.threads.length} thread rows, ${original.tables.settle.length} settle rows, ${original.tables.runs.length} run rows, ${original.tables.nodes.length} node rows, ${original.tables.subagents.length} subagent rows, ${original.tables.messages.length} message rows, ${original.tables.items.length} item rows (${original.tables.items.filter((r) => r.inline_work_output === 1).length} inline), ${original.tables.attempts.length} attempt rows, ${accepted.filter((e) => e.type === "thread.settled").length} settled events`);
  // Replay only what the original accepted, so both sides see the same sequence.
  const replayed = await applyAll(join(dir, "again.sqlite"), accepted);
  writeFileSync(join(dir, "oracle.json"), JSON.stringify({ events: accepted, steps: replayed.steps, tables: replayed.tables }));
  cargo("projection_writer_matches_original", { T3_PROJ_ORACLE: join(dir, "oracle.json") });
} finally {
  if (!process.env.T3_EVENTS_KEEP) rmSync(dir, { recursive: true, force: true });
}
