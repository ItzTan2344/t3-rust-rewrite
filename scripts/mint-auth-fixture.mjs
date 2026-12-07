// Makes rust/authed/fixture-home: a state folder holding one logged-in browser session, and
// rust/authed/session-cookie.txt: the cookie that opens it, and rust/authed/inputs.jsonl: the
// logged-in cases, from inputs.template.jsonl with the cookie filled in. Sessions last 30 days (SessionStore
// DEFAULT_SESSION_TTL), so re-run this and re-record the logged-in cases before then (ADR-014).
// Usage: node rust/scripts/mint-auth-fixture.mjs
import { spawn } from "node:child_process";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";

const BOOTSTRAP_TOKEN = "rust-anything-recording-bootstrap-token-v1"; // same as serve-original-desktop.mjs
const authed = resolve(import.meta.dirname, "../authed");
const home = resolve(authed, "fixture-home");

// The session cookie's name carries the port (t3_session_<port>): record with this same fixed port.
const port = 47831;
rmSync(home, { recursive: true, force: true });
mkdirSync(home, { recursive: true });

const child = spawn(process.execPath, [resolve(import.meta.dirname, "serve-original-desktop.mjs")], {
  env: { ...process.env, PORT: String(port), T3_KEEP_HOME: home },
  stdio: ["ignore", "inherit", "inherit"],
});
const base = `http://127.0.0.1:${port}`;
try {
  const deadline = Date.now() + 180_000;
  for (;;) {
    if (child.exitCode !== null) throw new Error(`server exited with ${child.exitCode}`);
    if (Date.now() > deadline) throw new Error("server not ready after 180s");
    const ok = await fetch(`${base}/.well-known/t3/environment`).then((r) => r.ok, () => false);
    if (ok) break;
    await new Promise((r) => setTimeout(r, 500));
  }
  const res = await fetch(`${base}/api/auth/browser-session`, {
    method: "POST",
    headers: { "content-type": "application/json", accept: "application/json" },
    body: JSON.stringify({ credential: BOOTSTRAP_TOKEN }),
  });
  const body = await res.text();
  if (!res.ok) throw new Error(`login failed: ${res.status} ${body}`);
  const cookie = res.headers.getSetCookie().map((c) => c.split(";")[0]).join("; ");
  if (!cookie) throw new Error("login answered without Set-Cookie");
  // Prove the cookie works before saving it.
  const session = await fetch(`${base}/api/auth/session`, { headers: { cookie, accept: "application/json" } }).then((r) => r.json());
  if (session.authenticated !== true) throw new Error(`cookie not accepted: ${JSON.stringify(session)}`);
  writeFileSync(resolve(authed, "session-cookie.txt"), cookie + "\n");
  const template = readFileSync(resolve(authed, "inputs.template.jsonl"), "utf8");
  writeFileSync(resolve(authed, "inputs.jsonl"), template.replaceAll("{{SESSION_COOKIE}}", cookie));
  console.log(`minted: session expires ${JSON.parse(body).expiresAt}`);
} finally {
  const exited = new Promise((r) => child.once("exit", r));
  child.kill(); // PID captured at spawn; never kill by name (AGENTS.md)
  await exited;
}
// The kill leaves the dead server's ownership lock and runtime file; every start would see them.
// Logs and provider probe caches are this run's, not state the cases depend on.
for (const p of ["userdata/server-runtime.json", "userdata/server-owner.sqlite", "userdata/server-owner.sqlite-journal", "userdata/logs", "caches"]) {
  rmSync(resolve(home, p), { recursive: true, force: true });
}
