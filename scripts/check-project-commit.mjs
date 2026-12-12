// Differential check of app/src/project_commit.rs: the same project commands run through the original
// (planProjectCommand, EventSink.commitProjectCommand, ProjectStore.apply) and through Rust on copies
// of one migrated database; project events, receipts and projection_projects must match afterwards.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-project-commit.mjs
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "../../apps/server/src/orchestration-v2/projectCommitOracle.ts";

const dir = mkdtempSync(join(tmpdir(), "t3-project-commit-"));
const [dbA, dbB] = [join(dir, "orig.sqlite"), join(dir, "rust.sqlite")];
await run(dbA, []); // migrate
copyFileSync(dbA, dbB);

const sel = { instanceId: "codex", model: "gpt-5" };
const script = (id) => ({ id, name: id, command: "x", icon: "play", runOnWorktreeCreate: false });
let n = 0;
const step = (command) => ({ command: { commandId: `c${++n}`, projectId: "p1", ...command }, eventId: `ev${n}`, now: 1_700_000_000_000 + n * 1000 });
const steps = [
  step({ type: "project.meta.update", title: "ghost" }), // missing project: rejected
  step({ type: "project.create", title: "One", workspaceRoot: "/w/one", defaultModelSelection: sel, scripts: [script("build")] }),
  step({ type: "project.create", title: "Dup", workspaceRoot: "/w/dup" }), // already exists
  step({ type: "project.create", projectId: "p2", title: "Two", workspaceRoot: "/w/one" }), // workspace conflict
  step({ type: "project.create", projectId: "p2", title: "Two", workspaceRoot: "/w/two" }),
  step({ type: "project.create", projectId: "p3", title: "Bad", workspaceRoot: "/w/three", scripts: [script("Bad Id")] }),
  step({ type: "project.meta.update", title: "Renamed", autoPull: true, pinned: true }),
  step({ type: "project.meta.update", pinned: true, archived: true, defaultThreadEnvMode: "worktree" }),
  step({ type: "project.meta.update", pinned: false }),
  step({ type: "project.meta.update", scripts: [script("test")], faviconPath: "f.png", defaultModelSelection: null }),
  step({ type: "project.meta.update", workspaceRoot: "/w/two" }), // conflict with p2
  step({ type: "project.meta.update", workspaceRoot: "/w/moved" }),
  { ...step({ type: "project.meta.update", projectId: "p2", title: "Two b" }) },
  step({ type: "project.delete" }),
  step({ type: "project.meta.update", title: "after delete" }),
  step({ type: "project.delete" }),
  step({ type: "project.create", projectId: "p4", title: "Reuse", workspaceRoot: "/w/one" }), // /w/one is free again
];
// A repeated command id returns the first receipt without a second event.
const repeat = step({ type: "project.meta.update", projectId: "p2", title: "Again" });
steps.push(repeat, { ...repeat, eventId: "ev-again", now: repeat.now + 5000 });
// A project command that reuses a thread command's id is refused, receipt and all.
steps.push(
  { threadReceipt: { commandId: "c-thread", threadId: "t1", commandType: "thread.pin" }, now: 1_700_000_900_000 },
  { ...step({ type: "project.meta.update", projectId: "p2", title: "Stolen id" }), command: { commandId: "c-thread", projectId: "p2", type: "project.meta.update", title: "Stolen id" } },
);
const stepsFile = join(dir, "steps.json");
writeFileSync(stepsFile, JSON.stringify(steps));

const original = await run(dbA, steps);
const out = join(dir, "rust-out.json");
execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "project_commit_steps", "--", "--ignored", "--nocapture"], {
  stdio: "inherit",
  env: { ...process.env, T3_PROJECT_COMMIT_DB: dbB, T3_PROJECT_COMMIT_STEPS: stepsFile, T3_PROJECT_COMMIT_OUT: out },
});
const rust = JSON.parse((await import("node:fs")).readFileSync(out, "utf8"));

const J = (v) => JSON.stringify(v);
const normalize = (value) => (typeof value === "string" && /^[[{]/.test(value) ? sortKeys(JSON.parse(value)) : value);
function sortKeys(v) {
  if (Array.isArray(v)) return v.map(sortKeys);
  if (v && typeof v === "object") return Object.fromEntries(Object.keys(v).sort().map((k) => [k, sortKeys(v[k])]));
  return v;
}
const dump = (path) => {
  const db = new DatabaseSync(path, { readOnly: true });
  const rows = (sql) => db.prepare(sql).all().map((r) => Object.fromEntries(Object.entries(r).map(([k, v]) => [k, normalize(v)])));
  return {
    events: rows("SELECT * FROM orchestration_events WHERE aggregate_kind = 'project' ORDER BY sequence"),
    receipts: rows("SELECT * FROM orchestration_command_receipts ORDER BY command_id"),
    projects: rows("SELECT * FROM projection_projects ORDER BY project_id"),
  };
};
let bad = 0;
const check = (name, a, b) => {
  if (J(a) === J(b)) return console.log(`${name}: ${Array.isArray(a) ? a.length : ""} match`);
  bad++;
  const i = a.findIndex((x, k) => J(x) !== J(b[k]));
  console.log(`${name}: DIFFER at ${i}\n  original ${J(a[i])}\n  rust     ${J(b[i])}`);
};
const [a, b] = [dump(dbA), dump(dbB)];
const shape = (r) => sortKeys(r.error && typeof r.error !== "string" ? { error: true } : r.error && !r.commandId ? { error: true } : r);
check("receipts returned", original.map(shape), rust.map(shape));
for (const key of Object.keys(a)) check(key, a[key], b[key]);
console.log(`${a.events.length} events, ${a.receipts.filter((r) => r.status === "rejected").length} rejected receipts`);
process.exit(bad ? 1 : 0);
