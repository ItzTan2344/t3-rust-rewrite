// WebSocket RPC cases (MAP Next 2): `app record` sees HTTP only, so /ws gets its own recorder.
// Usage: node ws-record.mjs record|replay <case dir> -- <command that starts the server on PORT>
// <case dir> holds inputs.jsonl and gets cases/<name>.json. Each input line:
//   {"name", "requests": [{"tag", "payload"}], "chunks": 1, "timeout_ms": 15000, "wait_ms": 0, "any_sequence": false}
// Requests go out together on one socket. Stream chunks are Acked as the web client does; after
// `chunks` chunks a stream is interrupted. Frames are grouped per request, since the server may
// interleave them. `record` runs the server twice and keeps a case only when both runs agree.
// Logs in with the minted fixture cookie (ADR-014), so the server must run on port 47831.
import { execFileSync, spawn } from "node:child_process";
import { cpSync, existsSync, mkdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { hostname, tmpdir, userInfo } from "node:os";
import { join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";

const PORT = 47831;
const BASE = `http://127.0.0.1:${PORT}`;
const [mode, dir, sep, ...command] = process.argv.slice(2);
if (!["record", "replay"].includes(mode) || !dir || sep !== "--" || command.length === 0) {
  console.error("usage: ws-record.mjs record|replay <case dir> -- <server command>");
  process.exit(2);
}
const cookie = readFileSync(resolve(import.meta.dirname, "../authed/session-cookie.txt"), "utf8").trim();
// `{{WORKSPACE}}` in an input is an empty folder made fresh for each server run, so project cases
// carry no machine path; answers name it `<workspace>`.
const WORKSPACE = join(tmpdir(), "t3-ws-cases-workspace");
// `{{REPLAY_AGENT}}`: T3's free dev ACP agent (apps/server/scripts/dev-replay-agent.ts) with its
// showcase transcript, copied fresh for each run beside the workspace, so cases can start real runs
// without a paid model. `{{NODE}}` runs it. Answers name them `<replay>` and `<node>`.
const jsonInner = (text) => JSON.stringify(text).slice(1, -1);
const REPLAY = join(tmpdir(), "t3-ws-cases-replay");
// `{{REPO}}`: a fresh git checkout whose origin is on GitHub, so cases read a repository identity
// (ADR-023). Git answers with the long, slash-separated path: every spelling becomes `<repo>`.
const REPO = join(tmpdir(), "t3-ws-cases-repo");
const makeRepo = () => {
  rmSync(REPO, { recursive: true, force: true });
  mkdirSync(REPO, { recursive: true });
  execFileSync("git", ["-C", REPO, "init", "-q"]);
  execFileSync("git", ["-C", REPO, "remote", "add", "origin", "https://github.com/pingdotgg/t3code.git"]);
};
makeRepo();
const repoSpellings = [...new Set([REPO, realpathSync.native(REPO)].flatMap((p) => [p, p.replaceAll("\\", "/")]))]
  .sort((a, b) => b.length - a.length)
  .map(jsonInner);
const SCRIPTS = resolve(import.meta.dirname, "../../apps/server/scripts");
const rawInputs = readFileSync(join(dir, "inputs.jsonl"), "utf8")
  .split("\n")
  .filter((line) => line.trim());
// `WS_ONLY=a,b`: run just these cases (others are left as recorded).
const only = process.env.WS_ONLY?.split(",");
const inputs = rawInputs.filter((line) => !only || only.includes(JSON.parse(line).name)).map((line) =>
  JSON.parse(
    line
      .replaceAll("{{WORKSPACE}}", jsonInner(WORKSPACE))
      .replaceAll("{{REPO}}", jsonInner(REPO))
      .replaceAll("{{REPLAY_AGENT}}", jsonInner(join(REPLAY, "dev-replay-agent.ts")))
      .replaceAll("{{NODE}}", jsonInner(process.execPath)),
  ),
);

// Values that differ per run: the recorded shape keeps their kind, not their value.
const NORMALIZE = [
  [/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi, "<uuid>"],
  [/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z/g, "<time>"],
  [/\b[0-9a-f]{32}\b/g, "<trace>"],
  [/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g, "<token>"],
  [/[A-Za-z]:\\\\[^"]*?t3-(front|port-record-desktop)-[^"\\]*/g, "<home>"],
];
const normalize = (value, anySequence = false) => {
  let text = JSON.stringify(value);
  for (const spelling of repoSpellings) text = text.replaceAll(spelling, "<repo>");
  text = text
    .replaceAll(jsonInner(WORKSPACE), "<workspace>")
    .replaceAll(jsonInner(REPLAY), "<replay>")
    .replaceAll(jsonInner(process.execPath), "<node>");
  for (const [pattern, replacement] of NORMALIZE) text = text.replace(pattern, replacement);
  text = text.replace(/"fiberId":\d+/g, '"fiberId":"<fiber>"');
  // Epoch milliseconds of this decade.
  text = text.replace(/(?<=[:\[,])1[789]\d{11}(?=[,\]}])/g, '"<ms>"');
  // ADR-013: a provider's versionAdvisory and latestVersionStatus come from an online lookup that
  // lands whenever it lands; they belong to the startup outbound cases (MAP Next 3), not here.
  const outbound = new Set(["versionAdvisory", "latestVersionStatus"]);
  // The machine's user and host names (remoteOpenTargets) stay out of the public cases.
  const machine = { [userInfo().username]: "<user>", [hostname()]: "<host>", [`${hostname()}.local`]: "<host>.local" };
  return JSON.parse(text, (key, value) =>
    outbound.has(key)
      ? undefined
      : // How long a replayed turn's steps took: wall-clock, not behavior.
        key === "durationMs" && typeof value === "number"
        ? "<duration>"
        : // `any_sequence`: after a streamed turn, how many events it wrote is timing.
          anySequence && SEQUENCE_KEYS.has(key) && typeof value === "number"
          ? "<seq>"
        : // A history cursor is base64url JSON that carries the snapshot sequence: kept readable.
          anySequence && key === "historyCursor" && typeof value === "string"
          ? `cursor:${JSON.stringify({ ...JSON.parse(Buffer.from(value, "base64url").toString("utf8")), seq: "<seq>" })}`
        : typeof value === "string" && Object.hasOwn(machine, value)
          ? machine[value]
          : value,
  );
};

const SEQUENCE_KEYS = new Set(["sequence", "snapshotSequence", "asOfSequence"]);

// The JSON path and both values where two transcripts first differ.
function firstDifference(a, b, path = "$") {
  if (isDeepStrictEqual(a, b)) return undefined;
  if (a && b && typeof a === "object" && typeof b === "object" && Array.isArray(a) === Array.isArray(b)) {
    for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
      const found = firstDifference(a[key], b[key], `${path}.${key}`);
      if (found) return found;
    }
  }
  return `${path}: expected ${JSON.stringify(a)?.slice(0, 200)}, got ${JSON.stringify(b)?.slice(0, 200)}`;
}

// Removes the value at a `$.a.b.0` path and returns it, so the rest is compared without it.
function takeAt(value, path) {
  const keys = path.split(".").slice(1);
  const last = keys.pop();
  const parent = keys.reduce((v, k) => v?.[k], value);
  if (parent === undefined || parent === null) return undefined;
  const taken = parent[last];
  delete parent[last];
  return taken;
}

async function withServer(run) {
  rmSync(WORKSPACE, { recursive: true, force: true });
  mkdirSync(WORKSPACE, { recursive: true });
  makeRepo();
  rmSync(REPLAY, { recursive: true, force: true });
  mkdirSync(join(REPLAY, "dev-replay"), { recursive: true });
  cpSync(join(SCRIPTS, "dev-replay-agent.ts"), join(REPLAY, "dev-replay-agent.ts"));
  cpSync(join(SCRIPTS, "dev-replay", "showcase_transcript.ndjson"), join(REPLAY, "dev-replay", "showcase_transcript.ndjson"));
  const child = spawn(command[0], command.slice(1), {
    env: { ...process.env, PORT: String(PORT) },
    stdio: ["ignore", "ignore", "inherit"],
  });
  try {
    const deadline = Date.now() + 180_000;
    for (;;) {
      if (child.exitCode !== null) throw new Error(`server exited (${child.exitCode}) before it was ready`);
      const ready = await fetch(`${BASE}/.well-known/t3/environment`).then((r) => r.ok, () => false);
      if (ready) break;
      if (Date.now() > deadline) throw new Error("server not ready after 180 s");
      await new Promise((r) => setTimeout(r, 250));
    }
    return await run();
  } finally {
    // shortcut: kills the direct child only; the front door's Windows job takes the original with it.
    child.kill();
    await new Promise((r) => (child.exitCode !== null ? r() : child.once("exit", r)));
  }
}

async function runCase(input) {
  // `wait_ms`: let background work (a provider turn) settle before this case reads its result.
  if (input.wait_ms) await new Promise((r) => setTimeout(r, input.wait_ms));
  const ticket = await fetch(`${BASE}/api/auth/websocket-ticket/rpc`, {
    method: "POST",
    headers: { cookie },
  }).then((r) => r.json());
  if (!ticket.ticket) throw new Error(`no ticket: ${JSON.stringify(ticket)}`);
  const ws = new WebSocket(`ws://127.0.0.1:${PORT}/ws?orchestrationProtocol=2&wsTicket=${ticket.ticket}`);
  const byRequest = Object.fromEntries(input.requests.map((_, i) => [String(i + 1), []]));
  const other = [];
  const chunkLimit = input.chunks ?? 1;
  const chunks = {};
  return await new Promise((done) => {
    const finish = (end) => {
      clearTimeout(timer);
      ws.onclose = null;
      ws.close();
      done(normalize({ requests: byRequest, other, end }, input.any_sequence));
    };
    const timer = setTimeout(() => finish("timeout"), input.timeout_ms ?? 15_000);
    const pending = () => Object.values(byRequest).some((frames) => !frames.some((f) => f._tag === "Exit"));
    ws.onopen = () => {
      input.requests.forEach(({ tag, payload }, i) =>
        ws.send(JSON.stringify({ _tag: "Request", id: String(i + 1), tag, payload: payload ?? {}, headers: [] })),
      );
    };
    ws.onmessage = (event) => {
      for (const line of String(event.data).split("\n").filter(Boolean)) {
        const frame = JSON.parse(line);
        const id = frame.requestId === undefined ? undefined : String(frame.requestId);
        if (id === undefined || !byRequest[id]) {
          other.push(frame);
          continue;
        }
        // Chunks already in flight when the Interrupt went out are timing, not behavior.
        if (frame._tag === "Chunk" && chunks[id] >= chunkLimit) {
          ws.send(JSON.stringify({ _tag: "Ack", requestId: id }));
          continue;
        }
        byRequest[id].push(frame);
        if (frame._tag === "Chunk") {
          ws.send(JSON.stringify({ _tag: "Ack", requestId: id }));
          chunks[id] = (chunks[id] ?? 0) + 1;
          if (chunks[id] === chunkLimit) ws.send(JSON.stringify({ _tag: "Interrupt", requestId: id, interruptors: [] }));
        }
      }
      if (!pending()) finish("all-exited");
    };
    ws.onclose = (event) => finish(`closed ${event.code}`);
  });
}

// `"scenario": "auth-access"`: one socket holds subscribeAuthAccess while each step writes auth
// state over HTTP or opens and closes other sockets. The case is what each step answered and the
// stream events seen after it (`settle_ms` later), so event timing inside a step does not matter.
async function runAuthAccessScenario(input) {
  const settle = () => new Promise((r) => setTimeout(r, input.settle_ms ?? 600));
  const post = (path, body, as = cookie) =>
    fetch(`${BASE}${path}`, {
      method: "POST",
      headers: { cookie: as, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  const answer = async (response) => ({ status: response.status, body: await response.json().catch(() => null) });
  const closes = [];
  const openSocket = async (as) => {
    const { ticket } = await post("/api/auth/websocket-ticket/rpc", undefined, as).then((r) => r.json());
    const ws = new WebSocket(`ws://127.0.0.1:${PORT}/ws?orchestrationProtocol=2&wsTicket=${ticket}`);
    await new Promise((ok, fail) => ((ws.onopen = ok), (ws.onerror = fail)));
    return ws;
  };
  let events = [];
  const subscriber = await openSocket(cookie);
  subscriber.onmessage = (event) => {
    for (const line of String(event.data).split("\n").filter(Boolean)) {
      const frame = JSON.parse(line);
      if (frame._tag !== "Chunk" || String(frame.requestId) !== "1") continue;
      events.push(...frame.values);
      subscriber.send(JSON.stringify({ _tag: "Ack", requestId: "1" }));
    }
  };
  subscriber.send(JSON.stringify({ _tag: "Request", id: "1", tag: "subscribeAuthAccess", payload: {}, headers: [] }));
  const steps = [];
  const step = async (name, run) => {
    const answered = await run();
    await settle();
    // Pairing codes are random: the case keeps that one was answered, not which.
    const shown = JSON.parse(JSON.stringify(answered ?? null), (key, value) => (key === "credential" ? "<credential>" : value));
    steps.push({ step: name, answered: shown, events });
    events = [];
  };
  let second, client, clientCookie, link;
  await step("subscribe", () => undefined);
  await step("open-second-socket", async () => void (second = await openSocket(cookie)));
  await step("close-second-socket", () => void second.close());
  await step("create-pairing-link", async () => {
    const created = await answer(await post("/api/auth/pairing-token", { label: "Phone" }));
    link = created.body;
    return created;
  });
  await step("revoke-pairing-link", async () => answer(await post("/api/auth/pairing-links/revoke", { id: link.id })));
  await step("create-second-pairing-link", async () => {
    const created = await answer(await post("/api/auth/pairing-token", {}));
    link = created.body;
    return created;
  });
  await step("sign-in-with-link", async () => {
    const response = await post("/api/auth/browser-session", { credential: link.credential }, "");
    clientCookie = (response.headers.get("set-cookie") ?? "").split(";")[0];
    return answer(response);
  });
  await step("open-client-socket", async () => {
    client = await openSocket(clientCookie);
    client.onclose = (event) => closes.push({ socket: "client", code: event.code });
  });
  await step("revoke-client", async () => {
    const { sessionId } = await fetch(`${BASE}/api/auth/session`, { headers: { cookie: clientCookie } }).then((r) => r.json());
    return answer(await post("/api/auth/clients/revoke", { sessionId }));
  });
  await step("create-third-pairing-link", async () => {
    const created = await answer(await post("/api/auth/pairing-token", {}));
    link = created.body;
    return created;
  });
  await step("sign-in-and-revoke-others", async () => {
    const response = await post("/api/auth/browser-session", { credential: link?.credential ?? "" }, "");
    return answer(await post("/api/auth/clients/revoke-others")).then((others) => ({ signIn: response.status, others }));
  });
  subscriber.onmessage = null;
  subscriber.close();
  return normalize({ steps, closes });
}

// `"scenario": "shell"`: one socket holds orchestration.subscribeShell while each step sends one
// command on its own socket. The case is each step's answer and the shell items seen after it
// (`settle_ms` later), flattened across chunks, so batching inside a step does not matter.
async function runShellScenario(input) {
  const settle = () => new Promise((r) => setTimeout(r, input.settle_ms ?? 600));
  const { ticket } = await fetch(`${BASE}/api/auth/websocket-ticket/rpc`, { method: "POST", headers: { cookie } }).then((r) => r.json());
  const subscriber = new WebSocket(`ws://127.0.0.1:${PORT}/ws?orchestrationProtocol=2&wsTicket=${ticket}`);
  await new Promise((ok, fail) => ((subscriber.onopen = ok), (subscriber.onerror = fail)));
  let items = [];
  subscriber.onmessage = (event) => {
    for (const line of String(event.data).split("\n").filter(Boolean)) {
      const frame = JSON.parse(line);
      if (String(frame.requestId) !== "1") continue;
      if (frame._tag !== "Chunk") {
        items.push(frame);
        continue;
      }
      items.push(...frame.values);
      subscriber.send(JSON.stringify({ _tag: "Ack", requestId: "1" }));
    }
  };
  subscriber.send(JSON.stringify({ _tag: "Request", id: "1", tag: "orchestration.subscribeShell", payload: input.payload, headers: [] }));
  const steps = [];
  await settle();
  steps.push({ step: "subscribe", items });
  items = [];
  for (const { name, tag, payload } of input.steps) {
    const answered = await runCase({ requests: [{ tag, payload }] });
    await settle();
    steps.push({ step: name, answered: answered.requests["1"], items });
    items = [];
  }
  subscriber.onmessage = null;
  subscriber.close();
  return normalize({ steps }, input.any_sequence);
}

// `"scenario": "shell-resume"`: reads the HTTP shell snapshot (`/api/orchestration/shell`, as a
// client with `httpSnapshotFallback` does), runs `steps`, then opens each of `resumes` on its own
// socket with `{{CURSOR}}` (that snapshot's sequence), `{{BEYOND}}` (a cursor past the head) and
// `{{IDENTITIES}}` (its `projectIdentities`) filled in. The case is each resume's items and frames.
async function runShellResumeScenario(input) {
  const settle = () => new Promise((r) => setTimeout(r, input.settle_ms ?? 600));
  const http = await fetch(`${BASE}/api/orchestration/shell?omitIdleSubagents=1&omitOlderSettled=1`, { headers: { cookie, "x-t3-orchestration-protocol": "2" } });
  if (!http.ok) throw new Error(`shell snapshot answered ${http.status}`);
  const { snapshotSequence, projectIdentities } = await http.json();
  const steps = [];
  for (const { name, tag, payload } of input.steps) {
    const answered = await runCase({ requests: [{ tag, payload }] });
    steps.push({ step: name, answered: answered.requests["1"] });
  }
  for (const { name, payload } of input.resumes) {
    const filled = JSON.parse(
      JSON.stringify(payload)
        .replaceAll('"{{CURSOR}}"', String(snapshotSequence))
        .replaceAll('"{{BEYOND}}"', String(snapshotSequence + 1_000_000))
        .replaceAll("{{IDENTITIES}}", projectIdentities),
    );
    const { ticket } = await fetch(`${BASE}/api/auth/websocket-ticket/rpc`, { method: "POST", headers: { cookie } }).then((r) => r.json());
    const ws = new WebSocket(`ws://127.0.0.1:${PORT}/ws?orchestrationProtocol=2&wsTicket=${ticket}`);
    await new Promise((ok, fail) => ((ws.onopen = ok), (ws.onerror = fail)));
    const items = [];
    ws.onmessage = (event) => {
      for (const line of String(event.data).split("\n").filter(Boolean)) {
        const frame = JSON.parse(line);
        if (String(frame.requestId) !== "1") continue;
        if (frame._tag !== "Chunk") {
          items.push(frame);
          continue;
        }
        items.push(...frame.values);
        ws.send(JSON.stringify({ _tag: "Ack", requestId: "1" }));
      }
    };
    ws.send(JSON.stringify({ _tag: "Request", id: "1", tag: "orchestration.subscribeShell", payload: filled, headers: [] }));
    await settle();
    ws.onmessage = null;
    ws.close();
    steps.push({ resume: name, items });
  }
  return normalize({ steps }, input.any_sequence);
}

// `"scenario": "thread-resume"`: runs `steps` in order. A step with `cursor: "<name>"` (and
// `thread`) runs nothing: it reads that thread's HTTP bounded snapshot sequence, as the client's
// cursor, into `{{CURSOR:<name>}}`. A step with `wait_ms` waits that long after it runs. Then each of
// `resumes` opens orchestration.subscribeThread on its own socket; one with `live` keeps its socket
// while those steps run. The case is each resume's items and frames, flattened across chunks.
async function runThreadResumeScenario(input) {
  const settle = (ms) => new Promise((r) => setTimeout(r, ms ?? input.settle_ms ?? 600));
  const cursors = {};
  const steps = [];
  const runStep = async ({ name, tag, payload, cursor, thread, wait_ms }) => {
    if (cursor) {
      const http = await fetch(`${BASE}/api/orchestration/threads/${thread}/bounded`, { headers: { cookie, "x-t3-orchestration-protocol": "2" } });
      if (!http.ok) throw new Error(`thread snapshot answered ${http.status}`);
      cursors[cursor] = (await http.json()).snapshotSequence;
      return;
    }
    const answered = await runCase({ requests: [{ tag, payload }] });
    if (wait_ms) await settle(wait_ms);
    steps.push({ step: name, answered: answered.requests["1"] });
  };
  for (const step of input.steps) await runStep(step);
  for (const { name, payload, live } of input.resumes) {
    const filled = JSON.parse(
      JSON.stringify(payload).replace(/"\{\{CURSOR:([^}]+)\}\}"/g, (_, key) => {
        if (cursors[key] === undefined) throw new Error(`no cursor ${key}`);
        return String(cursors[key]);
      }),
    );
    const { ticket } = await fetch(`${BASE}/api/auth/websocket-ticket/rpc`, { method: "POST", headers: { cookie } }).then((r) => r.json());
    const ws = new WebSocket(`ws://127.0.0.1:${PORT}/ws?orchestrationProtocol=2&wsTicket=${ticket}`);
    await new Promise((ok, fail) => ((ws.onopen = ok), (ws.onerror = fail)));
    let items = [];
    ws.onmessage = (event) => {
      for (const line of String(event.data).split("\n").filter(Boolean)) {
        const frame = JSON.parse(line);
        if (String(frame.requestId) !== "1") continue;
        if (frame._tag !== "Chunk") {
          items.push(frame);
          continue;
        }
        // Which chunks of a streamed message get committed is provider timing, even run to run
        // on the original: streaming updates stay out of the case, settled ones stay in.
        items.push(...frame.values.filter((value) => value.event?.payload?.streaming !== true));
        ws.send(JSON.stringify({ _tag: "Ack", requestId: "1" }));
      }
    };
    ws.send(JSON.stringify({ _tag: "Request", id: "1", tag: "orchestration.subscribeThread", payload: filled, headers: [] }));
    await settle();
    steps.push({ resume: name, items });
    for (const step of live ?? []) {
      items = [];
      await runStep(step);
      await settle();
      steps.push({ live: step.name, items });
    }
    ws.onmessage = null;
    ws.close();
  }
  return normalize({ steps }, input.any_sequence);
}

// Provider checks run in the background after start; cases begin once none is pending, so the
// answers do not depend on how fast the server came up.
async function waitForProviderChecks() {
  const deadline = Date.now() + 120_000;
  for (;;) {
    const config = await runCase({ requests: [{ tag: "server.getConfig" }] });
    const pending = JSON.stringify(config).includes("has not been checked in this session yet");
    if (!pending) return;
    if (Date.now() > deadline) throw new Error("provider checks still pending after 120 s");
    await new Promise((r) => setTimeout(r, 500));
  }
}

async function runAll() {
  return await withServer(async () => {
    await waitForProviderChecks();
    const results = {};
    for (const input of inputs)
      results[input.name] =
        input.scenario === "auth-access"
          ? await runAuthAccessScenario(input)
          : input.scenario === "shell"
            ? await runShellScenario(input)
            : input.scenario === "shell-resume"
              ? await runShellResumeScenario(input)
              : input.scenario === "thread-resume"
                ? await runThreadResumeScenario(input)
                : await runCase(input);
    return results;
  });
}

const casesDir = join(dir, "cases");
if (mode === "record") {
  const [first, second] = [await runAll(), await runAll()];
  mkdirSync(casesDir, { recursive: true });
  let kept = 0;
  for (const input of inputs) {
    if (!isDeepStrictEqual(first[input.name], second[input.name])) {
      console.log(`UNSTABLE ${input.name}: the two runs differ, not saved`);
      writeFileSync(join(casesDir, `${input.name}.unstable.json`), JSON.stringify([first[input.name], second[input.name]], null, 2));
      continue;
    }
    const raw = rawInputs.find((line) => JSON.parse(line).name === input.name);
    writeFileSync(join(casesDir, `${input.name}.json`), JSON.stringify({ input: JSON.parse(raw), transcript: first[input.name] }, null, 2) + "\n");
    kept++;
  }
  console.log(`${kept}/${inputs.length} cases recorded`);
} else {
  // Differences the user accepted: {"case", "path", "reason"} per line. Each must still differ.
  const knownFile = join(dir, "known-diffs.jsonl");
  const known = existsSync(knownFile)
    ? readFileSync(knownFile, "utf8").split("\n").filter((l) => l.trim()).map((l) => JSON.parse(l))
    : [];
  const results = await runAll();
  // `WS_ACTUAL=<file>`: also write what this run answered, to read a failure in full.
  if (process.env.WS_ACTUAL) writeFileSync(process.env.WS_ACTUAL, JSON.stringify(results, null, 1));
  let passed = 0, total = 0, accepted = 0;
  for (const input of inputs) {
    const file = join(casesDir, `${input.name}.json`);
    if (!existsSync(file)) continue;
    total++;
    const expected = JSON.parse(readFileSync(file, "utf8")).transcript;
    const actual = results[input.name];
    let stale = false;
    for (const { path } of known.filter((k) => k.case === input.name)) {
      const [e, a] = [takeAt(expected, path), takeAt(actual, path)];
      if (isDeepStrictEqual(e, a)) stale = true;
      else accepted++;
    }
    if (stale) console.log(`FAIL ${input.name}: a known difference no longer differs; remove it from known-diffs.jsonl`);
    else if (isDeepStrictEqual(expected, actual)) passed++;
    else console.log(`FAIL ${input.name} at ${firstDifference(expected, results[input.name])}`);
  }
  console.log(`${passed}/${total} cases passed${accepted ? ` (weaker: ${accepted} accepted difference(s) from known-diffs.jsonl)` : ""}`);
  process.exitCode = passed === total ? 0 : 1;
}
