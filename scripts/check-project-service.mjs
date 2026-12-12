// Differential check of app/src/project_service.rs: project updates and deletes run through the
// original ProjectService (the unit test's stand-in layers over a database file) and through Rust on
// a copy of the database the original built, replaying the original's clock and event ids. The
// answers, events, receipts and project rows must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-project-service.mjs
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "../../apps/server/src/project/projectServiceOracle.ts";

const dir = mkdtempSync(join(tmpdir(), "t3-project-service-"));
const [dbA, dbB] = [join(dir, "orig.sqlite"), join(dir, "rust.sqlite")];
let n = 0;
const id = () => `c${++n}`;
const create = (projectId, root) => ({ op: "create", input: { commandId: id(), projectId, title: projectId, workspaceRoot: root } });
const setup = [create("p1", "/w/one"), create("p2", "/w/two"), create("p3", "/w/three"), create("p4", "/w/four"), { op: "delete", input: { commandId: id(), projectId: "p4" } }];
const setupAnswers = await run(dbA, setup);
if (setupAnswers.some((a) => a.err)) console.log("setup refusals:", JSON.stringify(setupAnswers.filter((a) => a.err)));
copyFileSync(dbA, dbB);

const up = (projectId, extra, commandId = id()) => ({ op: "update", input: { commandId, projectId, ...extra } });
const del = (projectId, commandId = id()) => ({ op: "delete", input: { commandId, projectId } });
const retry = up("p1", { title: "Retried" });
const reused = id();
const steps = [
  up("p1", { title: "One" }), up("p1", { faviconPath: "icon.png" }), up("p1", { faviconPath: null }), up("p1", { pinned: true }), up("p1", { pinned: true }),
  up("p1", { archived: true }), up("p1", { archived: false }), up("p1", { pinned: false, title: "One again", archived: true }), up("p1", {}),
  up("nope", { title: "x" }), up("p4", { title: "deleted" }), del("nope"), del("p4"),
  retry, { ...retry },
  up("p2", { title: "Two" }, reused), del("p2", reused), up("p2", { title: "Two b" }),
  del("p3", "c-del-p3"), del("p3", "c-del-p3"), del("p3"), up("p3", { title: "gone" }),
];
const original = await run(dbA, steps);

const read = new DatabaseSync(dbA, { readOnly: true });
const stepInfo = steps.map((s) => {
  const receipt = read.prepare("SELECT accepted_at FROM orchestration_command_receipts WHERE command_id = ?").get(s.input.commandId);
  const event = read.prepare("SELECT event_id FROM orchestration_events WHERE command_id = ? ORDER BY sequence LIMIT 1").get(s.input.commandId);
  return { ...s, eventId: event?.event_id ?? "unused", now: Date.parse(receipt?.accepted_at ?? "2026-01-01T00:00:00.000Z") };
});
read.close();
writeFileSync(join(dir, "steps.json"), JSON.stringify(stepInfo));
const out = join(dir, "rust.json");
execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "project_service_steps", "--", "--ignored", "--nocapture"], {
  stdio: "inherit",
  env: { ...process.env, T3_PROJECT_SVC_DB: dbB, T3_PROJECT_SVC_STEPS: join(dir, "steps.json"), T3_PROJECT_SVC_OUT: out },
});
const rust = JSON.parse(readFileSync(out, "utf8"));

const J = JSON.stringify;
const sortKeys = (v) => (Array.isArray(v) ? v.map(sortKeys) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sortKeys(v[k])])) : v);
const norm = (v) => { if (typeof v !== "string" || !/^[[{]/.test(v)) return v; try { return sortKeys(JSON.parse(v)); } catch { return v; } };
const dump = (path) => {
  const db = new DatabaseSync(path, { readOnly: true });
  const rows = (sql) => db.prepare(sql).all().map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, norm(v)])));
  return {
    events: rows("SELECT * FROM orchestration_events WHERE aggregate_kind = 'project' ORDER BY sequence"),
    receipts: rows("SELECT * FROM orchestration_command_receipts ORDER BY command_id"),
    projects: rows("SELECT * FROM projection_projects ORDER BY project_id"),
  };
};
// What the original answers when it declines nothing: only answers Rust gave are compared with it.
const clean = (a) => Object.fromEntries(Object.entries(a).filter(([, v]) => v !== undefined && !(typeof v === "object" && v !== null)));
let bad = 0;
const declined = rust.filter((r) => r.declined).length;
// A first delete of a live project also clears its settings overrides (the caller's job): expect the flag.
const deleted = new Set(["p4"]);
const expectedClear = steps.map((st, i) => {
  if (st.op !== "delete" || !original[i].ok) return undefined;
  const first = !deleted.has(st.input.projectId);
  deleted.add(st.input.projectId);
  return first;
});
const flagDrift = steps.map((st, i) => (expectedClear[i] !== undefined && rust[i].ok?.clearOverrides !== expectedClear[i] ? i : -1)).filter((i) => i >= 0);
if (flagDrift.length) { bad++; console.log(`clearOverrides DIFFER at ${J(flagDrift)}`); }
const drift = steps.map((s, i) => [s, original[i], rust[i]]).filter(([, o, r]) => {
  if (r.ok) return !o.ok;
  return J(sortKeys(clean(o))) !== J(sortKeys(r.err ? r : {}));
});
if (drift.length) { bad++; const [s, o, r] = drift[0]; console.log(`answers DIFFER in ${drift.length} of ${steps.length}; first ${J(s)}\n  original ${J(o)}\n  rust     ${J(r)}`); }
else console.log(`answers: ${steps.length} match (${original.filter((o) => o.ok).length} ok, ${original.filter((o) => o.err).length} errors)`);
const [a, b] = [dump(dbA), dump(dbB)];
for (const key of Object.keys(a)) {
  if (J(a[key]) === J(b[key])) continue;
  bad++;
  const k = Math.max(0, a[key].findIndex((r, i) => J(r) !== J(b[key][i])));
  console.log(`${key}: DIFFER (original ${a[key].length}, rust ${b[key].length}) at ${k}\n  original ${J(a[key][k] ?? null).slice(0, 500)}\n  rust     ${J(b[key][k] ?? null).slice(0, 500)}`);
}
console.log(`${steps.length} steps, ${declined} declined by Rust, ${a.events.length} events, ${a.receipts.length} receipts`);
process.exit(bad ? 1 : 0);
