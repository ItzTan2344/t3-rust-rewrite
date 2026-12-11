// Startup outbound calls (ADR-013, MAP Next 3): start the server, send it no requests, and log
// every host it connects to until it goes quiet.
// Usage, from the repo root: node rust/scripts/startup-record.mjs record|replay <case.json> -- <server command>
// The server runs on PORT 47831 (desktop fixture, ADR-014). A local logging proxy goes in
// HTTP(S)_PROXY with NODE_USE_ENV_PROXY=1, so Node's fetch/http and provider CLIs it spawns tunnel
// through it. Tunnels reach the real hosts, as a normal start does. A target is `CONNECT host:port`
// (https) or `METHOD http://host/path` (plain http, query dropped). Order and counts are timing, so a
// case is a set. `record` runs twice: targets seen both times are `required`, the rest `optional`
// (printed as noise). `replay` passes when every required target is seen and nothing outside the two.
import { spawn } from "node:child_process";
import { createServer, request as httpRequest } from "node:http";
import { connect } from "node:net";
import { readFileSync, writeFileSync } from "node:fs";

const PORT = 47831;
const QUIET_MS = Number(process.env.STARTUP_QUIET_MS ?? 15000);
const MAX_MS = Number(process.env.STARTUP_MAX_MS ?? 120000);
const [mode, file, sep, ...command] = process.argv.slice(2);
if (!["record", "replay"].includes(mode) || !file || sep !== "--" || command.length === 0) {
  console.error("usage: startup-record.mjs record|replay <case.json> -- <server command>");
  process.exit(2);
}

const run = async () => {
  const seen = new Set();
  let last = Date.now();
  const note = (target) => {
    if (!seen.has(target)) last = Date.now();
    seen.add(target);
  };
  const proxy = createServer((req, res) => {
    const url = new URL(req.url);
    note(`${req.method} ${url.origin}${url.pathname}`);
    const upstream = httpRequest(url, { method: req.method, headers: req.headers }, (up) => {
      res.writeHead(up.statusCode ?? 502, up.headers);
      up.pipe(res);
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  proxy.on("connect", (req, socket, head) => {
    note(`CONNECT ${req.url}`);
    const [host, port] = [req.url.slice(0, req.url.lastIndexOf(":")), Number(req.url.split(":").pop())];
    const upstream = connect(port, host.replace(/^\[|\]$/g, ""), () => {
      socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      upstream.write(head);
      upstream.pipe(socket);
      socket.pipe(upstream);
    });
    upstream.on("error", () => socket.destroy());
    socket.on("error", () => upstream.destroy());
  });
  await new Promise((r) => proxy.listen(0, "127.0.0.1", r));
  const proxyUrl = `http://127.0.0.1:${proxy.address().port}`;
  const noProxy = ["127.0.0.1", "localhost", "::1", process.env.NO_PROXY].filter(Boolean).join(",");
  const env = {
    ...process.env,
    PORT: String(PORT),
    NODE_USE_ENV_PROXY: "1",
    HTTP_PROXY: proxyUrl,
    HTTPS_PROXY: proxyUrl,
    http_proxy: proxyUrl,
    https_proxy: proxyUrl,
    NO_PROXY: noProxy,
    no_proxy: noProxy,
  };
  const child = spawn(command[0], command.slice(1), { env, stdio: "ignore" });
  const start = Date.now();
  try {
    for (;;) {
      if (child.exitCode !== null) throw new Error(`server exited (${child.exitCode}) before it was ready`);
      const ready = await fetch(`http://127.0.0.1:${PORT}/.well-known/t3/environment`).then((r) => r.ok, () => false);
      if (ready) break;
      if (Date.now() - start > 180000) throw new Error("server not ready after 180 s");
      await new Promise((r) => setTimeout(r, 250));
    }
    last = Math.max(last, Date.now());
    while (Date.now() - last < QUIET_MS && Date.now() - start < MAX_MS) await new Promise((r) => setTimeout(r, 500));
  } finally {
    // shortcut: kills the direct child only; the front door's Windows job takes the original with it.
    child.kill();
    proxy.close();
    proxy.closeAllConnections?.();
  }
  return [...seen].sort();
};

if (mode === "record") {
  const [a, b] = [await run(), await run()];
  const required = a.filter((t) => b.includes(t));
  const optional = [...new Set([...a, ...b])].filter((t) => !required.includes(t)).sort();
  writeFileSync(file, JSON.stringify({ required, optional }, null, 2) + "\n");
  console.log(`required ${required.length}:\n  ${required.join("\n  ")}`);
  if (optional.length) console.log(`noise (seen in one run only) ${optional.length}:\n  ${optional.join("\n  ")}`);
} else {
  const { required, optional } = JSON.parse(readFileSync(file, "utf8"));
  const actual = await run();
  const missing = required.filter((t) => !actual.includes(t));
  const extra = actual.filter((t) => !required.includes(t) && !optional.includes(t));
  for (const t of missing) console.log(`missing: ${t}`);
  for (const t of extra) console.log(`extra:   ${t}`);
  console.log(missing.length + extra.length === 0 ? "pass" : "FAIL");
  process.exitCode = missing.length + extra.length === 0 ? 0 : 1;
}
