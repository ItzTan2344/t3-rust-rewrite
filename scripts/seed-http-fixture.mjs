// Makes rust/authed/fixture-home-http: a copy of the minted fixture-home (same session cookie) with
// one project and one empty thread (`thread-http-1`), so the logged-in HTTP thread routes read a real
// thread. A copy, because the WebSocket cases expect fixture-home's database to be empty. No turn is
// started: that would launch a provider. Run after mint-auth-fixture.mjs, with Node 26.
// Usage: node rust/scripts/seed-http-fixture.mjs
import { execFileSync, spawn } from "node:child_process";
import { cpSync, mkdirSync, readFileSync, rmSync } from "node:fs";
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
  ws.close();
  console.log("seeded thread-http-1");
} finally {
  const exited = new Promise((r) => child.once("exit", r));
  child.kill(); // PID captured at spawn; never kill by name (AGENTS.md)
  await exited;
}
// Same cleanup as mint-auth-fixture.mjs: the killed server's lock, runtime file, logs and caches.
for (const p of ["userdata/server-runtime.json", "userdata/server-owner.sqlite", "userdata/server-owner.sqlite-journal", "userdata/logs", "caches"]) {
  rmSync(resolve(home, p), { recursive: true, force: true });
}
