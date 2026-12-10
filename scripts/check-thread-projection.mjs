// Differential check of the front door's getThreadProjection and subscribeThread snapshot
// (app/src/thread_projection.rs) against
// the original on a snapshot copy of a database (default: the live install, read only).
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-thread-projection.mjs [db] [limit]
// Needs the scaffold file apps/server/src/orchestration-v2/threadProjectionOracle.ts (rust/scaffold).
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { homedir, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { projectAll } from "../../apps/server/src/orchestration-v2/threadProjectionOracle.ts";

const source = process.argv[2] || join(homedir(), ".t3", "userdata", "statev2.sqlite");
const limit = Number(process.argv[3] ?? 400);
const dir = mkdtempSync(join(tmpdir(), "t3-projection-check-"));
try {
  const db = join(dir, "statev2.sqlite");
  // A consistent copy: the source is opened read only and never written.
  const live = new DatabaseSync(source, { readOnly: true });
  live.exec(`VACUUM INTO '${db.replaceAll("'", "''")}'`);
  live.close();
  // A second copy where every request card's request is pending, so old cards join the window.
  const pending = join(dir, "pending.sqlite");
  const copy = new DatabaseSync(db);
  copy.exec(`VACUUM INTO '${pending.replaceAll("'", "''")}'`);
  copy.close();
  const edit = new DatabaseSync(pending);
  edit.exec(`UPDATE orchestration_v2_projection_runtime_requests SET status = 'pending'
    WHERE runtime_request_id IN (
      SELECT json_extract(payload_json, '$.requestId') FROM orchestration_v2_projection_turn_items
      WHERE type IN ('approval_request', 'user_input_request'))`);
  console.log(`${edit.prepare("SELECT changes() AS n").get().n} requests marked pending`);
  edit.close();
  const cases = [];
  // getThreadProjection, then subscribeThread's snapshot as the web client asks for it and bare.
  const variants = [
    undefined,
    { deferWork: true, compactTurnItems: true, dedupeBodies: true, compactIds: true },
    { deferWork: false, compactTurnItems: false, dedupeBodies: false, compactIds: false },
  ];
  for (const flags of variants)
    for (const file of [db, pending])
      cases.push(...(await projectAll(file, limit, flags)).map((c) => ({ db: file, flags, ...c })));
  const oracle = join(dir, "oracle.json");
  writeFileSync(oracle, JSON.stringify({ cases }));
  console.log(`${cases.length} threads recorded (${cases.filter((c) => c.error).length} errors)`);
  execFileSync(
    "cargo",
    ["test", "--quiet", "--manifest-path", resolve(import.meta.dirname, "../app/Cargo.toml"),
      "thread_projection_matches_original", "--", "--ignored", "--nocapture"],
    { stdio: "inherit", env: { ...process.env, T3_PROJECTION_ORACLE: oracle } },
  );
} finally {
  if (!process.env.T3_PROJECTION_KEEP) rmSync(dir, { recursive: true, force: true });
}
