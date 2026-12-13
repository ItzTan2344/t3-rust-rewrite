// Differential check of app/src/dispatch.rs: thread flag commands run through the original
// Orchestrator.dispatch (the replay harness over a database file) and through Rust on a copy of the
// database the original had built. Rust replays the original's clock and event ids, taken from its
// receipts and events; answers, events, receipts, projections and the marker must match.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-dispatch.mjs
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run, modelSelection } from "../../apps/server/src/orchestration-v2/dispatchOracle.ts";
import { run as commit } from "../../apps/server/src/orchestration-v2/commitCommandOracle.ts";
import { CodexProviderCapabilitiesV2 } from "../../apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.ts";

const dir = mkdtempSync(join(tmpdir(), "t3-dispatch-"));
const [dbA, dbB] = [join(dir, "orig.sqlite"), join(dir, "rust.sqlite")];
let n = 0;
const cmd = (type, threadId, extra = {}) => ({ type, commandId: `c${++n}`, threadId, ...extra });
const create = (threadId) => cmd("thread.create", threadId, { projectId: "project-1", title: threadId, modelSelection, runtimeMode: "full-access", interactionMode: "default", branch: null, worktreePath: null, createdBy: "user", creationSource: "web" });

// Setup, original only: threads in the states the checks need.
const threads = ["t-plain", "t-pinned", "t-settled", "t-archived", "t-deleted", "t-tagged", "t-settled-2", "t-busy", "t-queued", "t-cohort", "t-prep", "t-link", "t-queue2", "t-ask", "t-block", "t-typed", "t-wake", "t-tool", "t-cohort2", "t-bg", "t-bg-sub", "t-bg-aw", "t-bg-free", "t-bg-rb", "t-bg-tool", "t-att", "t-cohort3", "t-acp", "t-req", "t-msg", "t-pr", "t-legacy"];
const setup = [
  ...threads.map(create),
  cmd("thread.pin", "t-pinned", { orderKey: "a0" }),
  cmd("thread.settle", "t-settled"), cmd("thread.settle", "t-settled-2"),
  cmd("thread.archive", "t-archived"),
  cmd("thread.delete", "t-deleted"),
  cmd("thread.tag.set", "t-tagged", { tag: "bug", tagged: true }),
  cmd("thread.metadata.update", "t-legacy", { linkedPullRequest: { projectId: "project-1", repository: "o/legacy", number: 3, url: "https://github.com/o/legacy/pull/3" } }),
];
// Side chats of t-parent: one live, one archived before the parent, one deleted, one with a running
// delegated task.
const fork = (source, target, sideChat) => ({ type: "thread.fork", commandId: `c${++n}`, sourceThreadId: source, targetThreadId: target, sourcePoint: { type: "latest_stable" }, ...(sideChat ? { sideChat: true } : {}), createdBy: "user", creationSource: "web" });
setup.push(create("t-parent"), fork("t-parent", "sc-1", true), fork("t-parent", "sc-2", true), fork("t-parent", "sc-3", true), fork("t-parent", "sc-busy", true),
  cmd("thread.archive", "sc-2"), cmd("thread.delete", "sc-3"));
const setupResults = await run(dbA, setup);
const failed = setupResults.filter((r) => r.err);
if (failed.length) console.log("setup refusals:", JSON.stringify(failed));
// Runs for mark-unread, committed through the real EventSink: completed runs, and on t-pinned a later
// run still going, so the shell's presented run has no completion time.
const runEvent = (threadId, id, ordinal, completedAt) => ({
  id: `ev-${id}`, type: "run.created", threadId, occurredAt: "2026-02-01T00:00:00.000Z",
  payload: { id, threadId, ordinal, providerInstanceId: modelSelection.instanceId, modelSelection, providerThreadId: null, userMessageId: `msg-${id}`, rootNodeId: null, activeAttemptId: null,
    status: completedAt ? "completed" : "running", requestedAt: "2026-02-01T00:00:00.000Z", startedAt: "2026-02-01T00:00:01.000Z", completedAt, checkpointId: null, contextHandoffId: null },
});
const runs = [["t-plain", "run-p1", 1, "2026-02-01T00:05:00.123Z"], ["t-settled", "run-s1", 1, "2026-02-01T00:06:00.000Z"], ["t-pinned", "run-k1", 1, "2026-02-01T00:07:00.000Z"], ["t-pinned", "run-k2", 2, null], ["t-tagged", "run-g1", 1, "2026-02-01T00:08:00.001Z"], ["t-queued", "run-q1", 1, "queued"], ["t-queue2", "run-q2", 1, "queued"], ["t-busy", "run-b1", 1, "2026-02-01T00:09:00.000Z"], ["t-cohort", "run-c1", 1, "2026-02-01T00:09:00.000Z"]];
const T = "2026-02-01T00:00:00.000Z";
const seed = runs.map(([t, id, o, at]) => {
  const e = runEvent(t, id, o, at === "queued" ? null : at);
  if (at === "queued") Object.assign(e.payload, { status: "queued", startedAt: null });
  return { commandId: `seed-${id}`, threadId: t, commandType: "run.start", acceptedAt: T, events: [e], effects: [], now: T };
});
// Provider sessions for archive and settle to detach: live, stopped and failed ones, one shared by two threads.
const session = (threadId, id, status, updatedAt, type = "provider-session.attached") => ({
  id: `ev-${id}-${threadId}`, type, threadId, driver: "codex", providerInstanceId: modelSelection.instanceId, occurredAt: T,
  payload: { id, driver: "codex", providerInstanceId: modelSelection.instanceId, status, cwd: "/work", model: null, capabilities: CodexProviderCapabilitiesV2, createdAt: T, updatedAt, lastError: null },
});
const sessions = [["t-plain", "ps-1", "ready", "2026-02-01T00:02:00.000Z"], ["t-plain", "ps-2", "stopped", "2026-02-01T00:01:00.000Z"], ["t-plain", "ps-0", "running", "2026-02-01T00:02:30.000Z"], ["t-tagged", "ps-3", "error", T], ["t-tagged", "ps-4", "waiting", T], ["t-settled", "ps-5", "starting", T], ["t-pinned", "ps-5", "starting", T], ["t-busy", "ps-6", "ready", T], ["sc-1", "ps-7", "ready", T], ["t-parent", "ps-8", "ready", T]];
// A session that cannot switch runtime mode in place: runtime mode and tool changes detach it (left to the original).
const acp = session("t-acp", "ps-acp", "ready", T);
acp.payload.capabilities = { ...CodexProviderCapabilitiesV2, sessions: { ...CodexProviderCapabilitiesV2.sessions, supportsRuntimeModeSwitchInSession: false } };
seed.push({ commandId: "seed-ps-acp", threadId: "t-acp", commandType: "provider-session.attach", acceptedAt: T, events: [acp], effects: [], now: T });
for (const [t, id, status, at] of sessions) seed.push({ commandId: `seed-${id}-${t}`, threadId: t, commandType: "provider-session.attach", acceptedAt: T, events: [session(t, id, status, at)], effects: [], now: T });
// App-owned delegated tasks: one still running (archive refuses), one finished (its cohort is not ported).
const subagent = (threadId, id, runId, status) => ({
  id: `ev-${id}`, type: "subagent.updated", threadId, occurredAt: T,
  payload: { id, threadId, runId, parentNodeId: `node-${id}`, origin: "app_owned", createdBy: "agent", driver: "codex", providerInstanceId: modelSelection.instanceId, providerThreadId: null, childThreadId: `child-${id}`, nativeTaskRef: null, prompt: "p", title: null, model: null, status, result: null, startedAt: T, completedAt: null, updatedAt: T },
});
seed.push({ commandId: "seed-sa-1", threadId: "t-busy", commandType: "run.start", acceptedAt: T, events: [subagent("t-busy", "sa-1", "run-b1", "running")], effects: [], now: T });
seed.push({ commandId: "seed-sa-3", threadId: "sc-busy", commandType: "run.start", acceptedAt: T, events: [subagent("sc-busy", "sa-3", null, "running")], effects: [], now: T });
seed.push({ commandId: "seed-sa-2", threadId: "t-cohort", commandType: "run.start", acceptedAt: T, events: [subagent("t-cohort", "sa-2", "run-c1", "completed")], effects: [], now: T });
// Archive's cancellations: a preparing run with an open attempt, open and settled nodes, its running
// workspace preparation item and another command; link requests closed by archive and settle.
const node = (id, kind, status, startedAt) => ({ id: `ev-${id}`, type: "node.updated", threadId: "t-prep", runId: "run-r1", occurredAt: T,
  payload: { id, threadId: "t-prep", runId: "run-r1", parentNodeId: kind === "root_turn" ? null : "node-r1", rootNodeId: "node-r1", kind, status, countsForRun: true, providerThreadId: null, providerTurnId: null, nativeItemRef: null, runtimeRequestId: null, checkpointScopeId: null, startedAt, completedAt: null } });
const item = (threadId, id, runId, ordinal, extra) => ({ id: `ev-${id}`, type: "turn-item.updated", threadId, ...(runId ? { runId } : {}), occurredAt: T,
  payload: { id, threadId, runId, nodeId: null, providerThreadId: null, providerTurnId: null, nativeItemRef: null, parentItemId: null, ordinal, title: null, startedAt: T, completedAt: null, updatedAt: T, ...extra } });
const link = (status, linkStatus) => ({ type: "link_request", status, linkStatus, reason: "Run it there." });
const prepRun = runEvent("t-prep", "run-r1", 1, null);
Object.assign(prepRun.payload, { status: "preparing", startedAt: null, rootNodeId: "node-r1", activeAttemptId: "att-r1" });
seed.push({ commandId: "seed-prep", threadId: "t-prep", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  prepRun,
  { id: "ev-att-r1", type: "run-attempt.created", threadId: "t-prep", runId: "run-r1", occurredAt: T, payload: { id: "att-r1", runId: "run-r1", attemptOrdinal: 1, rootNodeId: "node-r1", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-r1", providerTurnId: null, reason: "initial", status: "pending", startedAt: null, completedAt: null } },
  { id: "ev-att-r2", type: "run-attempt.created", threadId: "t-prep", runId: "run-r1", occurredAt: T, payload: { id: "att-r2", runId: "run-r1", attemptOrdinal: 2, rootNodeId: "node-r1", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-r1", providerTurnId: null, reason: "retry", status: "completed", startedAt: T, completedAt: T } },
  node("node-r2", "tool_call", "pending", null), node("node-r1", "root_turn", "running", T), node("node-r3", "reasoning", "completed", T), node("node-r0", "plan", "waiting", "2026-01-01T00:00:00.000Z"),
  item("t-prep", "item-r2", "run-r1", 2, { type: "command_execution", status: "running", input: "npm test" }),
  { ...item("t-prep", "item-r1", "run-r1", 1, { type: "command_execution", status: "running", input: "Preparing workspace" }), payload: { ...item("t-prep", "item-r1", "run-r1", 1, {}).payload, nodeId: "node-r1", type: "command_execution", status: "running", input: "Preparing workspace" } },
  item("t-prep", "item-r3", "run-r1", 3, link("waiting", "pending")),
] });
seed.push({ commandId: "seed-link", threadId: "t-link", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  item("t-link", "item-l2", null, 2, link("waiting", "pending")), item("t-link", "item-l1", null, 1, link("waiting", "pending")),
  item("t-link", "item-l3", null, 3, link("waiting", "linked")), item("t-link", "item-l4", null, 4, link("completed", "pending")),
] });
// Settle's cascade: questions answered by message are cancelled (one with its node and card, one
// whose node is gone), automatic queued runs are cancelled (an agent's, with a root node and attempt,
// and a scheduled one without); a live approval or a typed queued message refuses; a delegated wake
// stays with the original.
const T2 = "2026-02-01T00:03:00.000Z";
const ask = (threadId, id, nodeId, capability, createdAt) => ({ id: `ev-${id}`, type: "runtime-request.updated", threadId, occurredAt: T,
  payload: { id, nodeId, providerTurnId: null, nativeRequestRef: null, kind: "user_input", status: "pending", responseCapability: capability, createdAt, resolvedAt: null } });
const plainNode = (threadId, id, runId, kind, status) => ({ id: `ev-${id}`, type: "node.updated", threadId, ...(runId ? { runId } : {}), occurredAt: T,
  payload: { id, threadId, runId, parentNodeId: null, rootNodeId: id, kind, status, countsForRun: true, providerThreadId: null, providerTurnId: null, nativeItemRef: null, runtimeRequestId: null, checkpointScopeId: null, startedAt: T, completedAt: null } });
const message = (threadId, id, runId, extra) => ({ id: `ev-${id}`, type: "message.updated", threadId, runId, occurredAt: T,
  payload: { id, threadId, runId, nodeId: null, role: "user", text: "next", attachments: [], streaming: false, createdBy: "user", creationSource: "server", createdAt: T, updatedAt: T, ...extra } });
const queuedRun = (threadId, id, ordinal, extra = {}) => { const e = runEvent(threadId, id, ordinal, null); Object.assign(e.payload, { status: "queued", startedAt: null, ...extra }); return e; };
seed.push({ commandId: "seed-ask", threadId: "t-ask", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  runEvent("t-ask", "run-a1", 1, "2026-02-01T00:02:00.000Z"),
  plainNode("t-ask", "node-a1", "run-a1", "user_input_request", "waiting"),
  ask("t-ask", "rq-a1", "node-a1", { type: "message" }, T), ask("t-ask", "rq-a0", "node-gone", { type: "message" }, T2),
  { ...item("t-ask", "item-a1", "run-a1", 5, {}), payload: { ...item("t-ask", "item-a1", "run-a1", 5, {}).payload, nodeId: "node-a1", type: "user_input_request", status: "waiting", requestId: "rq-a1", questions: [], responseMode: "message" } },
  queuedRun("t-ask", "run-a2", 2, { rootNodeId: "node-a2", activeAttemptId: "att-a2" }),
  plainNode("t-ask", "node-a2", "run-a2", "root_turn", "pending"),
  { id: "ev-att-a2", type: "run-attempt.created", threadId: "t-ask", runId: "run-a2", occurredAt: T, payload: { id: "att-a2", runId: "run-a2", attemptOrdinal: 1, rootNodeId: "node-a2", providerInstanceId: modelSelection.instanceId, providerThreadId: "pt-a2", providerTurnId: null, reason: "initial", status: "pending", startedAt: null, completedAt: null } },
  message("t-ask", "msg-run-a2", "run-a2", { createdBy: "agent" }),
  queuedRun("t-ask", "run-a3", 3), message("t-ask", "msg-run-a3", "run-a3", { scheduledTaskId: "task-1" }),
] });
// A pending request on a finished run: changed tools wait for it.
seed.push({ commandId: "seed-req", threadId: "t-req", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [runEvent("t-req", "run-tr", 1, T), ask("t-req", "rq-tr", "node-tr", { type: "message" }, T)] });
seed.push({ commandId: "seed-block", threadId: "t-block", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  plainNode("t-block", "node-b1", null, "user_input_request", "waiting"), ask("t-block", "rq-b1", "node-b1", { type: "live", providerSessionId: "ps-6" }, T),
  queuedRun("t-block", "run-b9", 1), message("t-block", "msg-run-b9", "run-b9", {}),
] });
seed.push({ commandId: "seed-tool", threadId: "t-tool", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  { ...ask("t-tool", "rq-t1", "node-t1", { type: "message" }, T), payload: { ...ask("t-tool", "rq-t1", "node-t1", { type: "message" }, T).payload, kind: "dynamic_tool_call" } },
] });
seed.push({ commandId: "seed-typed", threadId: "t-typed", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  queuedRun("t-typed", "run-t1", 1), message("t-typed", "msg-run-t1", "run-t1", { createdBy: "agent" }),
  queuedRun("t-typed", "run-t2", 2), message("t-typed", "msg-run-t2", "run-t2", {}),
] });
// Cohorts: archive disposes each (runs with one, then runs of unsettled app-owned tasks), a settle
// wake disposes its parent run's.
const cohortRun = (threadId, id, ordinal, status, delegatedCompletion) => { const e = runEvent(threadId, id, ordinal, status === "completed" ? T : null); Object.assign(e.payload, { status, ...(status === "queued" ? { startedAt: null } : {}), ...(delegatedCompletion ? { delegatedCompletion } : {}) }); return e; };
const task = (threadId, id, runId, startedAt, extra) => { const e = subagent(threadId, id, runId, "completed"); Object.assign(e.payload, { childThreadId: null, startedAt, ...extra }); return e; };
seed.push({ commandId: "seed-wake", threadId: "t-wake", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  cohortRun("t-wake", "run-w0", 1, "completed", { disposition: "open", nextGeneration: 2, delivery: { generation: 1, messageId: "msg-run-w1", taskIds: ["sa-w0"] } }),
  task("t-wake", "sa-w0", "run-w0", T, { completionDelivery: { state: "claimed", observedByRunId: null } }), task("t-wake", "sa-w9", "run-w0", T, { completionDelivery: { state: "delivered", observedByRunId: "run-w0" } }),
  queuedRun("t-wake", "run-w1", 2), message("t-wake", "msg-run-w1", "run-w1", { createdBy: "system", delegatedCompletion: { parentRunId: "run-w0", generation: 1, taskIds: ["sa-w0"] } }),
] });
seed.push({ commandId: "seed-cohort2", threadId: "t-cohort2", commandType: "run.start", acceptedAt: T, now: T, effects: [], events: [
  cohortRun("t-cohort2", "run-d1", 1, "completed", { disposition: "open", reopenedAfterStop: true, nextGeneration: 3, delivery: { generation: 2, messageId: "msg-x", taskIds: [] } }),
  cohortRun("t-cohort2", "run-d2", 2, "queued", { disposition: "stopped", nextGeneration: 1, delivery: null }),
  cohortRun("t-cohort2", "run-d3", 3, "completed", null),
  task("t-cohort2", "sa-d1a", "run-d1", "2026-01-03T00:00:00.000Z", { completionDelivery: { state: "pending", observedByRunId: null } }),
  task("t-cohort2", "sa-d1b", "run-d1", "2026-01-02T00:00:00.000Z", { completionDelivery: { state: "acknowledged", observedByRunId: "run-d1" } }),
  task("t-cohort2", "sa-d1c", "run-d1", "2026-01-04T00:00:00.000Z", {}),
  task("t-cohort2", "sa-d3a", "run-d3", "2026-01-01T00:00:00.000Z", { completionDelivery: { state: "claimed", observedByRunId: null } }),
  task("t-cohort2", "sa-d3b", "run-d3", "2026-01-01T00:00:00.000Z", { completionDelivery: { state: "delivered", observedByRunId: "run-d3" } }),
  // A run whose only task is settled is not read; a still-running task already disposed is read but left alone.
  cohortRun("t-cohort2", "run-d4", 4, "completed", null),
  task("t-cohort2", "sa-d4", "run-d4", "2026-01-05T00:00:00.000Z", { completionDelivery: { state: "delivered", observedByRunId: "run-d4" } }),
  { ...task("t-cohort2", "sa-d1d", "run-d1", "2026-01-06T00:00:00.000Z", { completionDelivery: { state: "disposed", observedByRunId: null } }), payload: { ...task("t-cohort2", "sa-d1d", "run-d1", "2026-01-06T00:00:00.000Z", { completionDelivery: { state: "disposed", observedByRunId: null } }).payload, status: "running" } },
] });
// Settle's background-work rule: subagents, other tools and awaited work hold; plain commands,
// app-owned tasks, persistent tools, rolled-back runs' items and a thread without runs do not.
const subagentItem = (threadId, id, runId, ordinal, origin) => item(threadId, id, runId, ordinal, { type: "subagent", status: "running", subagentId: `node-${id}`, origin, driver: "codex", providerInstanceId: modelSelection.instanceId, childThreadId: null, prompt: "p", result: null });
const providerThread = (threadId, id, tasks) => ({ id: `ev-${id}`, type: "provider-thread.updated", threadId, driver: "codex", providerInstanceId: modelSelection.instanceId, occurredAt: T,
  payload: { id, driver: "codex", providerInstanceId: modelSelection.instanceId, providerSessionId: null, appThreadId: threadId, ownerNodeId: null, nativeThreadRef: null, nativeConversationHeadRef: null, status: "idle", firstRunOrdinal: 1, lastRunOrdinal: 1, handoffIds: [], forkedFrom: null, pendingBackgroundTasks: tasks, createdAt: T, updatedAt: T } });
const bg = (threadId, events) => seed.push({ commandId: `seed-${threadId}`, threadId, commandType: "run.start", acceptedAt: T, now: T, effects: [], events });
bg("t-bg", [item("t-bg", "item-bg", null, 1, { type: "command_execution", status: "running", input: "npm run dev" }), subagentItem("t-bg", "item-bg2", null, 2, "provider_native")]);
bg("t-bg-sub", [runEvent("t-bg-sub", "run-bs", 1, T), subagentItem("t-bg-sub", "item-bs", "run-bs", 1, "provider_native")]);
bg("t-bg-tool", [runEvent("t-bg-tool", "run-bt", 1, T), item("t-bg-tool", "item-bt", "run-bt", 1, { type: "dynamic_tool", status: "running", toolName: "build", input: {} })]);
bg("t-bg-aw", [runEvent("t-bg-aw", "run-ba", 1, T), providerThread("t-bg-aw", "pt-ba", [{ taskId: "task-free", kind: "command" }, { taskId: "task-aw", kind: "command", awaited: true }])]);
bg("t-bg-free", [runEvent("t-bg-free", "run-bf", 1, T), providerThread("t-bg-free", "pt-bf", [{ taskId: "task-dev", kind: "monitor" }]),
  item("t-bg-free", "item-bf1", "run-bf", 1, { type: "command_execution", status: "running", input: "npm run dev" }),
  subagentItem("t-bg-free", "item-bf2", "run-bf", 2, "app_owned"),
  item("t-bg-free", "item-bf3", "run-bf", 3, { type: "dynamic_tool", status: "running", toolName: "watch", input: { persistent: true } })]);
// Deleted while running: the cohort closes on the cancelled run; a pending turn start is cancelled
// with the deletion, a terminal cleanup is not.
seed.push({ commandId: "seed-t-cohort3", threadId: "t-cohort3", commandType: "run.start", acceptedAt: T, now: T, events: [cohortRun("t-cohort3", "run-e1", 1, "running", { disposition: "open", nextGeneration: 2, delivery: null })],
  effects: [{ id: "fx-turn", commandId: "seed-t-cohort3", threadId: "t-cohort3", request: { type: "provider-turn.start", runId: "run-e1" } }, { id: "fx-term", commandId: "seed-t-cohort3", threadId: "t-cohort3", request: { type: "terminal.cleanup" } }] });
// A message attachment: deletion's attachment cleanup stays with the original.
bg("t-att", [runEvent("t-att", "run-at", 1, T), message("t-att", "msg-run-at", "run-at", { attachments: [{ type: "image", id: "att-1", name: "a.png", mimeType: "image/png", sizeBytes: 10 }] })]);
// Stored open stats: an old open (its score decays), one with a key the schema drops, one it cannot read.
const visited = (t, opens) => seed.push({ commandId: `seed-visit-${t}`, threadId: t, commandType: "thread.visit", acceptedAt: T, now: T, effects: [],
  events: [{ id: `ev-visit-${t}`, type: "thread.visit-recorded", threadId: t, providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { lastVisitedAt: "2026-02-01T00:00:00.000Z", opens } }] });
visited("t-settled", { openedAt: Date.parse(T), scoredAt: Date.parse(T) - 5000, score: 3.25, picks: [{ query: "old pick", at: Date.parse(T) }, { query: "fix bug", at: Date.parse(T) }] });
visited("t-pinned", { openedAt: Date.parse(T), score: 1, picks: [], extra: true });
visited("t-tagged", { openedAt: Date.parse(T), score: -1, picks: [] });
// A message with no run of its own: the thread is no longer empty.
bg("t-msg", [message("t-msg", "msg-only", "run-none", {})]);
const rolledBack = runEvent("t-bg-rb", "run-br1", 1, T);
rolledBack.payload.status = "rolled_back";
bg("t-bg-rb", [rolledBack, subagentItem("t-bg-rb", "item-br", "run-br1", 1, "provider_native"), runEvent("t-bg-rb", "run-br2", 2, T)]);
// Pull request links commands cannot make: spellings of one key (folded on unlink, a watch kept),
// stack members and layers (unlink leaves a tombstone), a tombstone to link again.
{
  const db = new DatabaseSync(dbA, { readOnly: true });
  const stored = JSON.parse(db.prepare("SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = 't-pr'").get().payload_json);
  db.close();
  const W = (head) => ({ startedAt: T, headSha: head, failedChecks: [], passed: false, passedChecks: [], remarksThrough: T, remarkIds: [], conflicting: false, wakes: 0 });
  const pr = (host, repository, number, source, extra = {}) => ({ host, repository, number, url: `https://github.com/${repository.toLowerCase()}/pull/${number}`, source, linkedAt: T, snapshot: null, stack: null, ...extra });
  const layers = { kind: "native", id: "stack-1", number: 3, url: "https://github.com/owner/c/pull/3", base: "main", layers: [{ number: 3, headBranch: "c1", state: "open" }, { number: 4, headBranch: "c2", state: "open" }] };
  const pullRequests = [
    pr("github.com", "owner/x", 1, "stack-dismissed", { endedWatch: W("e1") }), pr("GitHub.com", "Owner/X", 1, "manual", { endedWatch: W("e2") }), pr("github.com", "OWNER/x", 1, "stack-dismissed", { watch: W("w") }),
    pr("github.com", "owner/b", 2, "stack"), pr("github.com", "owner/c", 3, "manual", { stack: layers }), pr("github.com", "owner/c", 4, "manual", { watch: W("w4") }),
    pr("github.com", "owner/e", 5, "agent", { watch: W("w5"), repositoryWebUrl: "https://github.com/owner/e" }), pr("github.com", "owner/f", 6, "stack-dismissed", { url: "https://github.com/owner/f/pull/6?from=stack" }),
    pr("github.com", "owner/s", 8, "manual", { stack: { ...layers, id: "stack-2", number: 20, layers: [{ number: 20, headBranch: "s1", state: "open" }] } }), pr("github.com", "owner/y", 7, "manual"), pr("github.com", "owner/y", 7, "created"),
  ];
  seed.push({ commandId: "seed-pr", threadId: "t-pr", commandType: "thread.pull-request.link", acceptedAt: T, now: T, effects: [],
    events: [{ id: "ev-seed-pr", type: "thread.pull-request-synced", threadId: "t-pr", providerInstanceId: modelSelection.instanceId, occurredAt: T, payload: { ...stored, pullRequests } }] });
}
const committed = await commit(dbA, seed);
if (committed.some((r) => r.error)) console.log("run seeding failed:", JSON.stringify(committed.filter((r) => r.error)));
copyFileSync(dbA, dbB);

const live = ["t-plain", "t-pinned", "t-settled", "t-archived", "t-deleted", "t-tagged"];
const checks = [cmd("thread.active.reorder", "t-settled-2", { orderKey: "s1" }), cmd("thread.pin.reorder", "t-settled-2", { orderKey: "s2" })];
for (const t of live) {
  checks.push(
    cmd("thread.pin", t), cmd("thread.pin", t, { orderKey: "k1" }), cmd("thread.pin", t, { orderKey: "k2" }),
    cmd("thread.pin.reorder", t, { orderKey: "k3" }), cmd("thread.pin.reorder", t, { orderKey: "k3" }),
    cmd("thread.active.reorder", t, { orderKey: "z1" }),
    cmd("thread.unpin", t), cmd("thread.unpin", t), cmd("thread.pin.reorder", t, { orderKey: "k4" }),
    cmd("thread.active.reorder", t, { orderKey: "z2" }),
    cmd("thread.tag.set", t, { tag: "bug", tagged: true }), cmd("thread.tag.set", t, { tag: "ux", tagged: true }), cmd("thread.tag.set", t, { tag: "bug", tagged: false }), cmd("thread.tag.set", t, { tag: "none", tagged: false }),
    cmd("thread.auto-settle.set", t, { enabled: false }), cmd("thread.auto-settle.set", t, { enabled: false }), cmd("thread.auto-settle.set", t, { enabled: true }),
    cmd("thread.interaction-mode.set", t, { interactionMode: "plan" }), cmd("thread.interaction-mode.set", t, { interactionMode: "default" }),
    cmd("thread.unsettle", t), cmd("thread.unsettle", t, { restoreUnsettledAt: "2026-01-02T03:04:05.000Z" }), cmd("thread.unsettle", t, { restoreUnsettledAt: null }), cmd("thread.unsettle", t, { restoreUnsettledAt: "not a time" }),
    cmd("thread.unarchive", t), cmd("thread.unarchive", t),
    cmd("thread.mark-unread", t), cmd("thread.mark-unread", t),
    cmd("thread.settle", t, { expectedLatestRunId: "run-other" }), cmd("thread.settle", t), cmd("thread.settle", t), cmd("thread.settle", t, { settledAt: "2026-01-05T00:00:00.000Z" }),
    cmd("thread.archive", t), cmd("thread.archive", t), cmd("thread.settle", t), cmd("thread.unarchive", t),
    cmd("thread.unsettle", t), cmd("thread.settle", t, { settledAt: "2026-01-06T00:00:00.000Z" }),
  );
}
checks.push(cmd("thread.settle", "t-pinned", { expectedLatestRunId: "run-k2" }), cmd("thread.settle", "t-pinned", { expectedLatestRunId: "run-k1" }), cmd("thread.settle", "t-plain", { expectedLatestRunId: "run-p1" }), cmd("thread.archive", "t-busy"), cmd("thread.settle", "t-busy"), cmd("thread.archive", "t-settled-2"),
  cmd("thread.settle", "t-link"), cmd("thread.archive", "t-link"), cmd("thread.archive", "t-prep"), cmd("thread.archive", "t-queue2"), cmd("thread.unarchive", "t-prep"), cmd("thread.archive", "t-prep"),
  cmd("thread.settle", "t-block"), cmd("thread.settle", "t-tool"), cmd("thread.settle", "t-typed"), cmd("thread.settle", "t-queued"), cmd("thread.settle", "t-ask"), cmd("thread.settle", "t-ask"), cmd("thread.unsettle", "t-ask"), cmd("thread.settle", "t-ask"),
  cmd("thread.archive", "t-parent"), cmd("thread.unarchive", "t-parent"), cmd("thread.archive", "t-parent"), cmd("thread.unarchive", "sc-1"), cmd("thread.unarchive", "t-parent"),
  cmd("thread.archive", "sc-1"), cmd("thread.unarchive", "sc-1"),
  cmd("thread.archive", "t-cohort"), cmd("thread.archive", "t-cohort2"), cmd("thread.settle", "t-wake"),
  ...["t-bg", "t-bg-sub", "t-bg-tool", "t-bg-aw", "t-bg-free", "t-bg-rb"].map((t) => cmd("thread.settle", t)));
// Runtime mode and tools: no detach here (Codex switches modes in place; no live session or unchanged
// tools), unfinished runs and pending requests refuse changed tools, equal tools in any key order pass.
const mode = (t, runtimeMode) => cmd("thread.runtime-mode.set", t, { runtimeMode });
const tools = (t, toolOverrides) => cmd("thread.tool-overrides.set", t, { toolOverrides });
checks.push(mode("t-plain", "approval-required"), mode("t-plain", "approval-required"), mode("t-deleted", "auto"), mode("t-archived", "auto"), mode("t-plain", "full-access"),
  tools("t-plain", { mcpServers: {}, skills: {} }), tools("t-acp", {}), tools("t-queued", {}), tools("t-queued", { skills: { review: false } }), tools("t-block", { skills: { review: false } }), tools("t-req", { skills: { review: false } }),
  tools("t-settled-2", { mcpServers: { github: false, linear: true }, skills: { review: true } }), tools("t-block", { skills: {} }),
  tools("t-settled-2", { skills: { review: true }, mcpServers: { linear: true, github: false } }), tools("t-settled-2", { mcpServers: { github: true, linear: true }, skills: { review: true } }),
  tools("t-deleted", {}), tools("t-archived", { skills: { x: true } }));
// Metadata: renames (the title effect only when the title changes), title regeneration, branch and
// worktree on threads with no live session, the expected-state checks, an empty-thread check.
const meta = (t, extra) => cmd("thread.metadata.update", t, extra);
checks.push(meta("t-settled-2", { title: "Renamed" }), meta("t-settled-2", { title: "Renamed" }), meta("t-settled-2", { regenerateTitle: true }), meta("t-settled-2", { regenerateTitle: false }),
  meta("t-settled-2", { regenerateTitle: true, title: "Both" }), meta("t-settled-2", { branch: "feat/x", worktreePath: "/w2" }), meta("t-settled-2", { expectedWorktreePath: "/other", title: "No" }),
  meta("t-settled-2", { expectedWorktreePath: "/w2", expectedBranch: "feat/x", worktreePath: null, branch: null }), meta("t-settled-2", { expectedBranch: "feat/x", title: "No" }),
  meta("t-queued", { expectedWorktreePath: null, expectedBranch: null, title: "Q" }), meta("t-plain", { worktreePath: null }), meta("t-plain", { expectedEmpty: true, title: "No" }),
  meta("t-req", { expectedEmpty: true, title: "No" }), meta("t-msg", { expectedEmpty: true, title: "No" }), meta("t-acp", { expectedEmpty: true, title: "Still empty" }), meta("t-acp", { expectedEmpty: false, branch: "b" }),
  meta("t-deleted", { title: "Gone" }),
  ...[["t-plain", "2026-03-01T00:00:00Z"], ["t-plain", "2026-02-01T00:00:00.000Z"], ["t-plain", "2026-03-01T00:00:00.000Z"], ["t-plain", "2026-02-01T00:00:00.000Z", true, "Fix  Bug"],
    ["t-plain", "2026-02-01T00:00:00.000Z", true, "fix bug"], ["t-plain", "2026-04-01T00:00:00.000Z", true, "other"], ["t-plain", "2026-04-01T00:00:00.000Z", true, ""], ["t-plain", "2026-04-01T00:00:00.000Z", false],
    ["t-settled", "2026-01-01T00:00:00.000Z", true, "fix bug"], ["t-pinned", "2026-01-01T00:00:00.000Z", true], ["t-tagged", "2026-05-01T00:00:00.000Z", true, "x".repeat(40)],
    ["t-archived", "2026-05-01T00:00:00.000Z"], ["t-deleted", "2026-05-01T00:00:00.000Z"], ["t-acp", "2026-02-30T00:00:00.000Z"], ["t-acp", "2026-05-01T00:00:00+07:00", true, "🎉".repeat(20)]]
    .map(([t, visitedAt, opened, searchQuery]) => cmd("thread.visit", t, { visitedAt, ...(opened === undefined ? {} : { opened }), ...(searchQuery === undefined ? {} : { searchQuery }) })),
  // Pull request links: a new link and the same one again, an equal key in another spelling, a URL
  // already linked under another key, link sources against a tombstone, unlinks with and without a tombstone.
  ...[["link", "t-settled-2", "github.com", "o/new", 9, "manual", { repositoryWebUrl: "https://github.com/o/new" }], ["link", "t-settled-2", "github.com", "o/new", 9, "agent"], ["link", "t-settled-2", "GitHub.com", "O/New", 9, "manual"],
    ["link", "t-settled-2", "github.com", "o/other", 10, "manual", { url: "https://github.com/o/new/pull/9" }], ["link", "t-settled-2", "github.com", "o/new", 11, "created", { url: "not a url" }],
    ["unlink", "t-settled-2", "github.com", "o/new", 9], ["unlink", "t-settled-2", "github.com", "o/new", 9], ["link", "t-settled-2", "github.com", "o/new", 9, "stack"], ["unlink", "t-settled-2", "github.com", "o/new", 9],
    ["link", "t-settled-2", "github.com", "o/new", 9, "stack-dismissed"], ["link", "t-settled-2", "github.com", "o/new", 9, "agent", { repositoryWebUrl: "https://github.com/o/new2" }],
    ["unlink", "t-pr", "github.com", "owner/x", 1], ["unlink", "t-pr", "github.com", "owner/b", 2], ["unlink", "t-pr", "github.com", "owner/c", 4], ["unlink", "t-pr", "github.com", "owner/c", 3], ["unlink", "t-pr", "github.com", "owner/e", 5],
    ["link", "t-pr", "github.com", "owner/f", 6, "stack"], ["link", "t-pr", "github.com", "owner/f", 6, "manual"], ["link", "t-pr", "github.com", "owner/b", 2, "created"], ["unlink", "t-pr", "github.com", "owner/y", 7], ["unlink", "t-pr", "github.com", "owner/s", 8],
    ["link", "t-deleted", "github.com", "o/r", 1, "manual"], ["unlink", "t-archived", "github.com", "o/r", 1]]
    .map(([op, t, host, repository, number, source, extra = {}]) => cmd(`thread.pull-request.${op}`, t, { host, repository, number,
      ...(op === "link" ? { url: `https://github.com/${repository.toLowerCase()}/pull/${number}`, source, ...extra } : {}) })),
  // Issue links: the key compares host and scope case-blind, the issue key exactly; a second link
  // and an unknown unlink leave the thread as it was.
  ...[["link", "t-settled-2", "github", "GitHub.com", "Owner/Repo", "12"], ["link", "t-settled-2", "github", "github.com", "owner/repo", "12"], ["link", "t-settled-2", "github", "github.com", "owner/repo", "13"],
    ["link", "t-settled-2", "linear", "linear.app", "team", "ENG-1"], ["link", "t-settled-2", "github", "github.com", "Owner/Repo", "12a"], ["unlink", "t-settled-2", "github", "GITHUB.COM", "owner/REPO", "12"],
    ["unlink", "t-settled-2", "github", "github.com", "owner/repo", "12"], ["unlink", "t-settled-2", "linear", "linear.app", "team", "eng-1"], ["link", "t-archived", "github", "github.com", "o/r", "1"],
    ["unlink", "t-plain", "github", "github.com", "o/r", "1"], ["link", "t-deleted", "github", "github.com", "o/r", "1"]]
    .map(([op, t, tracker, host, scope, key]) => cmd(`thread.issue.${op}`, t, { tracker, host, scope, key,
      ...(op === "link" ? { projectId: "project-1", url: `https://${host}/${scope}/issues/${key}`, displayKey: `#${key}`, title: `Issue ${key}`, source: key === "13" ? "agent" : "manual" } : {}) })), meta("t-archived", { title: "Archived rename" }), meta("t-acp", {}));
// A caller's mode limit (MCP tools) is rechecked against the thread's modes after the receipt check;
// its refusal records no receipt, so the same command passes once the limit allows it.
const limited = (t, runtimeMode, interactionMode, id) => ({ ...cmd("thread.tag.set", t, { tag: "limit", tagged: true }), ...(id ? { commandId: id } : {}), limit: { runtimeMode, interactionMode } });
checks.push(limited("t-plain", "auto", "default", "lim-1"), limited("t-plain", "full-access", "plan", "lim-1"), limited("t-plain", "full-access", "default", "lim-1"), limited("t-plain", "auto", "default", "lim-1"),
  limited("t-deleted", "approval-required", "plan"), limited("t-archived", "auto-accept-edits", "default"), { ...cmd("thread.interaction-mode.set", "t-tagged", { interactionMode: "plan" }), limit: { runtimeMode: "full-access", interactionMode: "plan" } },
  limited("t-tagged", "full-access", "plan"), { ...cmd("thread.archive", "t-parent"), limit: { runtimeMode: "auto", interactionMode: "plan" } });
// thread.create: a new thread, one with a renamed title and tool overrides, ids taken by a live
// thread and by a tombstone, a retry. thread.delete: a fresh thread used only if unused, threads in
// use (receipt only), runs, attempts, nodes, requests, cohorts and sessions of the seeded threads, a
// parent with its side chats, a deleted thread deleted again, a retry; then create over a tombstone.
const created = cmd("thread.create", "t-new", { projectId: "project-1", title: "New", modelSelection, runtimeMode: "auto", interactionMode: "plan", branch: "main", worktreePath: "/w", createdBy: "agent", creationSource: "web" });
checks.push(created, { ...created }, { ...create("t-new2"), titleRenamed: true, toolOverrides: { mcpServers: { github: false }, skills: { review: true } } }, create("t-plain"), create("t-deleted"),
  { ...cmd("thread.delete", "t-new2"), onlyIfUnused: true }, { ...cmd("thread.delete", "t-plain"), onlyIfUnused: true }, { ...cmd("thread.delete", "t-ask"), onlyIfUnused: true });
const deletion = cmd("thread.delete", "t-prep");
checks.push(deletion, { ...deletion }, ...["t-block", "t-cohort2", "t-busy", "t-tagged", "t-wake", "t-parent", "t-deleted", "t-queued", "t-cohort3"].map((t) => cmd("thread.delete", t)), create("t-new2"), create("t-prep"));
// A retry replays the first answer; an id reused on another thread conflicts; a rejection is remembered.
const first = cmd("thread.pin", "t-plain");
checks.push(first, { ...first }, { ...first, threadId: "t-tagged" });
const rejected = cmd("thread.unarchive", "t-plain");
checks.push(rejected, { ...rejected });
const original = await run(dbA, checks);

// What the original did: its clock and event ids per command.
const read = new DatabaseSync(dbA, { readOnly: true });
const receipt = (id) => read.prepare("SELECT accepted_at FROM orchestration_command_receipts WHERE command_id = ?").get(id);
const eventsOf = (id) => read.prepare("SELECT event_id FROM orchestration_events WHERE command_id = ? ORDER BY sequence").all(id).map((r) => r.event_id);
// The original's clock, replayed by event: each event's time, and the receipt's for a command
// that wrote none.
const timesOf = (id) => read.prepare("SELECT occurred_at FROM orchestration_events WHERE command_id = ? ORDER BY sequence").all(id).map((r) => Date.parse(r.occurred_at));
const steps = checks.map(({ limit, ...command }) => ({
  command,
  ...(limit ? { limit } : {}),
  eventIds: [...eventsOf(command.commandId), "unused"],
  eventTimes: timesOf(command.commandId),
  receiptTime: Date.parse(receipt(command.commandId)?.accepted_at ?? "2026-01-01T00:00:00.000Z"),
}));
read.close();
const rustRun = (db, name, list) => {
  writeFileSync(join(dir, `${name}.steps.json`), JSON.stringify(list));
  const out = join(dir, `${name}.json`);
  execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "dispatch_steps", "--", "--ignored", "--nocapture"], {
    stdio: "inherit",
    env: { ...process.env, T3_DISPATCH_DB: db, T3_DISPATCH_STEPS: join(dir, `${name}.steps.json`), T3_DISPATCH_OUT: out },
  });
  return JSON.parse(readFileSync(out, "utf8"));
};
const rust = rustRun(dbB, "rust", steps);

const J = JSON.stringify;
const sortKeys = (v) => (Array.isArray(v) ? v.map(sortKeys) : v && typeof v === "object" ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sortKeys(v[k])])) : v);
const norm = (v) => { if (typeof v !== "string" || !/^[[{]/.test(v)) return v; try { return sortKeys(JSON.parse(v)); } catch { return v; } };
const dump = (path) => {
  const db = new DatabaseSync(path, { readOnly: true });
  const result = {};
  for (const { name } of db.prepare("SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts%' AND name NOT LIKE '%migrations%' ORDER BY name").all()) {
    const q = db.prepare(`SELECT * FROM ${name}`);
    q.setReadBigInts(true);
    const rows = q.all().map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => !(name === "orchestration_v2_projection_metadata" && k === "updated_at") && !(name === "orchestration_v2_effect_outbox" && ["available_at", "created_at", "updated_at", "completed_at"].includes(k))).map(([k, v]) => [k, typeof v === "bigint" ? String(v) : norm(v)])));
    rows.sort((a, b) => (J(a) < J(b) ? -1 : 1));
    if (rows.length) result[name] = rows;
  }
  return result;
};
let bad = 0;
const declined = rust.map((r, i) => (r.declined ? i : -1)).filter((i) => i >= 0);
const drift = checks.map((c, i) => [c, original[i], rust[i]]).filter(([, o, r]) => J(sortKeys(o)) !== J(sortKeys(r)));
if (drift.length) { bad++; const [c, o, r] = drift[0]; console.log(`answers DIFFER in ${drift.length} of ${checks.length}; first ${J(c)}\n  original ${J(o)}\n  rust     ${J(r)}`); }
else console.log(`answers: ${checks.length} match (${original.filter((o) => o.ok).length} ok, ${original.filter((o) => o.ok?.replayed).length} replayed, ${original.filter((o) => o.err).length} refused)`);
const [a, b] = [dump(dbA), dump(dbB)];
for (const t of new Set([...Object.keys(a), ...Object.keys(b)])) {
  if (J(a[t]) === J(b[t])) continue;
  bad++;
  const x = a[t] ?? [], y = b[t] ?? [];
  const k = Math.max(0, x.findIndex((r, i) => J(r) !== J(y[i])));
  console.log(`${t}: DIFFER (original ${x.length} rows, rust ${y.length}) at ${k}\n  original ${J(x[k] ?? null).slice(0, 600)}\n  rust     ${J(y[k] ?? null).slice(0, 600)}`);
}
if (declined.length) { bad++; console.log(`Rust declined ${declined.length} checked commands; first ${J(checks[declined[0]])}: ${rust[declined[0]].declined}`); }
// Cases left to the original: Rust must decline them and write nothing.
const dbC = join(dir, "probe.sqlite");
copyFileSync(dbB, dbC);
const probes = [cmd("thread.pull-request.link", "t-settled-2", { host: "gitlab.com", repository: "g/r", number: 1, url: "https://gitlab.com/g/r/-/merge_requests/1", source: "manual" }),
  cmd("thread.pull-request.unlink", "t-legacy", { host: "github.com", repository: "o/legacy", number: 3 }), meta("t-settled-2", { continuation: { messageId: "m-c", text: "go" } }), meta("t-settled-2", { limitRecovery: null }), meta("t-settled-2", { linkedPullRequest: null }), meta("t-acp", { worktreePath: "/moved" }), mode("t-acp", "auto"), tools("t-acp", { skills: { review: false } }), cmd("thread.settle", "t-missing"), cmd("thread.delete", "t-att"), { ...create("t-new3"), initialMessage: { messageId: "m-1", text: "hi", attachments: [] } }];
const probed = rustRun(dbC, "probe", probes.map((command) => ({ command, eventIds: ["unused"], eventTimes: [], receiptTime: Date.parse(T) })));
const notDeclined = probed.filter((r) => !r.declined);
if (notDeclined.length || J(dump(dbC)) !== J(b)) { bad++; console.log(`probes: ${notDeclined.length} of ${probes.length} not declined, database ${J(dump(dbC)) === J(b) ? "unchanged" : "CHANGED"}: ${J(probed)}`); }
else console.log(`probes: ${probes.length} declined (${probed.map((r) => r.declined).join("; ")}), database unchanged`);
console.log(`${checks.length} commands, ${declined.length} declined by Rust, tables with rows ${Object.keys(a).length}, events ${a.orchestration_events?.length}`);
process.exit(bad ? 1 : 0);
