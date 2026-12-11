// Makes rust/authed/fixture-home-http: a copy of the minted fixture-home (same session cookie) with
// one project and one empty thread (`thread-http-1`), so the logged-in HTTP thread routes read a real
// thread. A copy, because the WebSocket cases expect fixture-home's database to be empty. No turn is
// started: that would launch a provider. Run after mint-auth-fixture.mjs, with Node 26.
// Usage: node rust/scripts/seed-http-fixture.mjs
import { execFileSync, spawn } from "node:child_process";
import { cpSync, mkdirSync, readFileSync, rmSync } from "node:fs";
import { homedir } from "node:os";
import { DatabaseSync } from "node:sqlite";
import { resolve } from "node:path";

const authed = resolve(import.meta.dirname, "../authed");
const home = resolve(authed, "fixture-home-http");
const cookie = readFileSync(resolve(authed, "session-cookie.txt"), "utf8").trim();
const port = 47831; // the cookie's name carries the port
rmSync(home, { recursive: true, force: true });
cpSync(resolve(authed, "fixture-home"), home, { recursive: true });
const workspace = resolve(home, "workspace");
mkdirSync(workspace, { recursive: true });
// Its own repository with no remote: otherwise git finds the checkout around it, and the project
// takes that checkout's identity (its GitHub owner) once the identity cache warms.
execFileSync("git", ["init", "-q", workspace]);

// T3_SEED_CLAUDE=1: also `thread-http-claude`, with 11 real Claude Code turns (Haiku, one word each), so the history
// route has entries and a cursor. Uses the user's own Claude sign-in: copied into the fixture's
// isolated config folder for this run only, and that folder is deleted afterwards (ADR-019).
// Replays read the stored turn; they never start Claude.
const claudeDir = resolve(home, "user-home", ".claude");
if (process.env.T3_SEED_CLAUDE === "1") {
  mkdirSync(claudeDir, { recursive: true });
  cpSync(resolve(homedir(), ".claude", ".credentials.json"), resolve(claudeDir, ".credentials.json"));
}
async function seedClaudeTurn(send) {
  await send("3", "orchestration.dispatchCommand", {
    type: "thread.create", commandId: "cmd-http-thread-claude", createdBy: "user", creationSource: "web",
    threadId: "thread-http-claude", projectId: "project-http-1", title: "Claude thread",
    modelSelection: { instanceId: "claudeAgent", model: "claude-haiku-5-5" }, runtimeMode: "approval-required",
    interactionMode: "default", branch: null, worktreePath: null,
  });
  // 11 turns: the bounded snapshot holds 10 user turns (THREAD_HISTORY_PAGE_POLICY), so the 11th
  // leaves older history behind a cursor.
  for (let turn = 1; turn <= 11; turn++) {
    await send(String(3 + turn), "orchestration.dispatchCommand", {
      type: "message.dispatch", commandId: `cmd-http-msg-claude-${turn}`, createdBy: "user", creationSource: "web",
      threadId: "thread-http-claude", messageId: `msg-http-claude-${turn}`,
      text: `Reply with the single word: hello${turn}. Do not use any tools.`, attachments: [],
      dispatchMode: { type: "start_immediately" },
    });
    await waitForRun(turn);
  }
}
async function waitForRun(turn) {
  const headers = { cookie, accept: "application/json", "x-t3-orchestration-protocol": "2" };
  const deadline = Date.now() + 300_000;
  for (;;) {
    const snap = await fetch(`${base}/api/orchestration/threads/thread-http-claude`, { headers }).then((r) => r.json());
    const run = snap.projection?.runs?.find((r) => r.ordinal === turn);
    if (run && !["preparing", "queued", "starting", "running", "waiting"].includes(run.status)) {
      console.log(`claude turn ${turn} ${run.status}`);
      if (run.status !== "completed") throw new Error(`claude turn ${turn} ended ${run.status}`);
      return;
    }
    if (Date.now() > deadline) throw new Error(`claude turn ${turn} not done after 300s: ${run?.status ?? "no run"}`);
    await new Promise((r) => setTimeout(r, 1000));
  }
}

const child = spawn(process.execPath, [resolve(import.meta.dirname, "serve-original-desktop.mjs")], {
  env: { ...process.env, PORT: String(port), T3_KEEP_HOME: home },
  stdio: ["ignore", "ignore", "inherit"],
});
const base = `http://127.0.0.1:${port}`;
try {
  const deadline = Date.now() + 180_000;
  for (;;) {
    if (child.exitCode !== null) throw new Error(`server exited with ${child.exitCode}`);
    if (Date.now() > deadline) throw new Error("server not ready after 180s");
    if (await fetch(`${base}/.well-known/t3/environment`).then((r) => r.ok, () => false)) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  const { ticket } = await fetch(`${base}/api/auth/websocket-ticket/rpc`, { method: "POST", headers: { cookie } }).then((r) => r.json());
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws?orchestrationProtocol=2&wsTicket=${ticket}`);
  await new Promise((ok, fail) => { ws.onopen = ok; ws.onerror = fail; });
  const send = (id, tag, payload) =>
    new Promise((ok, fail) => {
      ws.addEventListener("message", function on(e) {
        const frame = JSON.parse(e.data);
        if (frame._tag !== "Exit" || String(frame.requestId) !== id) return;
        ws.removeEventListener("message", on);
        frame.exit?._tag === "Success" ? ok() : fail(new Error(`${tag} failed: ${e.data}`));
      });
      ws.send(JSON.stringify({ _tag: "Request", id, tag, payload, headers: [] }));
    });
  await send("1", "projects.mutate", { type: "project.create", commandId: "cmd-http-project-1", projectId: "project-http-1", title: "HTTP cases", workspaceRoot: workspace });
  await send("2", "orchestration.dispatchCommand", {
    type: "thread.create", commandId: "cmd-http-thread-1", createdBy: "user", creationSource: "web",
    threadId: "thread-http-1", projectId: "project-http-1", title: "First thread",
    modelSelection: { instanceId: "codex", model: "gpt-5.5" }, runtimeMode: "approval-required",
    interactionMode: "default", branch: null, worktreePath: null,
  });
  console.log("seeded thread-http-1");
  if (process.env.T3_SEED_CLAUDE === "1") await seedClaudeTurn(send);
  ws.close();
} finally {
  const exited = new Promise((r) => child.once("exit", r));
  child.kill(); // PID captured at spawn; never kill by name (AGENTS.md)
  await exited;
  rmSync(claudeDir, { recursive: true, force: true }); // the copied sign-in, even when seeding failed
}
// A killed server leaves work it had not finished (the last turn's checkpoint, the provider
// session), which the next start completes a while later: replays would then see a moving sequence.
// Restart until a start writes nothing, each time waiting until no event has arrived for 10 s.
const maxSequence = () => {
  const db = new DatabaseSync(resolve(home, "userdata/statev2.sqlite"), { readOnly: true });
  try { return db.prepare("SELECT COALESCE(MAX(sequence), 0) AS m FROM orchestration_events").get().m; } finally { db.close(); }
};
for (let round = 1; ; round++) {
  if (round > 5) throw new Error("fixture still writing events after 5 starts");
  const before = maxSequence();
  const settle = spawn(process.execPath, [resolve(import.meta.dirname, "serve-original-desktop.mjs")], {
    env: { ...process.env, PORT: String(port), T3_KEEP_HOME: home },
    stdio: ["ignore", "ignore", "inherit"],
  });
  try {
    while (!(await fetch(`${base}/.well-known/t3/environment`).then((r) => r.ok, () => false))) {
      if (settle.exitCode !== null) throw new Error(`server exited with ${settle.exitCode}`);
      await new Promise((r) => setTimeout(r, 500));
    }
    let last = maxSequence(), quietSince = Date.now();
    while (Date.now() - quietSince < 10_000) {
      await new Promise((r) => setTimeout(r, 1000));
      const now = maxSequence();
      if (now !== last) { last = now; quietSince = Date.now(); }
    }
  } finally {
    const exited = new Promise((r) => settle.once("exit", r));
    settle.kill();
    await exited;
  }
  const after = maxSequence();
  console.log(`settle start ${round}: sequence ${before} -> ${after}`);
  if (after === before) break;
}
// The settle starts' provider checks write Claude's config there again (install ids, no sign-in).
rmSync(claudeDir, { recursive: true, force: true });
// Same cleanup as mint-auth-fixture.mjs: the killed server's lock, runtime file, logs and caches.
for (const p of ["userdata/server-runtime.json", "userdata/server-owner.sqlite", "userdata/server-owner.sqlite-journal", "userdata/logs", "caches"]) {
  rmSync(resolve(home, p), { recursive: true, force: true });
}
