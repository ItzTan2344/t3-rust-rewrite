// Differential check of app/src/thread_updates.rs against the original Orchestrator.dispatch's own
// `updatedThread` / `eventType` source lines (see threadUpdateOracle.ts).
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-thread-updates.mjs
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "../../apps/server/src/orchestration-v2/threadUpdateOracle.ts";

const A = "2020-01-01T00:00:00.000Z", B = "2021-06-01T12:00:00.000Z";
const NOW = 1_700_000_000_123, NOW_ISO = new Date(NOW).toISOString();
const PAST = new Date(NOW - 5000).toISOString(), FUTURE = new Date(NOW + 5000).toISOString();
const base = { threadId: "t1", title: "T", providerInstanceId: "codex", updatedAt: A, runtimeMode: "full-access", interactionMode: "default" };
const link = (extra = {}) => ({ host: "github.com", repository: "o/r", number: 1, url: "u", source: "manual", linkedAt: A, snapshot: null, stack: null, ...extra });
const watch = { until: "merged", checksPending: false };
const axes = {
  pinned: [{}, { pinnedAt: A, pinOrderKey: "k1" }, { pinnedAt: null, pinOrderKey: null }],
  settled: [{}, { settledOverride: "settled", settledAt: A }, { settledOverride: "settled", settledAt: null }, { settledOverride: "active", unsettledAt: A }, { settledOverride: "active" }, { settledOverride: "settled", settledAt: A, pinnedAt: A }],
  snooze: [{}, { snoozedUntil: FUTURE, snoozedAt: A }, { snoozedUntil: PAST, snoozedAt: A, lastSnoozeWakeAt: B }, { snoozedUntil: null, snoozedAt: null }],
  misc: [{}, { archivedAt: A, autoSettleDisabledAt: A, tags: ["a", "b"], toolOverrides: { x: 1 }, activeOrderKey: "z" }, { autoSettleDisabledAt: null, tags: null, titleRegeneration: { requestId: "r", startedAt: A }, guestShare: { token: "t" } }],
  prs: [{}, { pullRequests: [link({ watch }), link({ number: 2, endedWatch: watch }), link({ number: 3, watch, endedWatch: { until: "checks" } }), link({ number: 4 })] }, { pullRequests: null }, { pullRequests: [] }],
  recovery: [{}, { limitRecovery: { runId: "r", resetAt: FUTURE, autoResume: true, snooze: true, requestId: "q" } }, { limitRecovery: null }],
};
const threads = [{}];
for (const options of Object.values(axes)) {
  const next = [];
  for (const t of threads) for (const o of options) next.push({ ...t, ...o });
  threads.length = 0;
  threads.push(...next);
}
// 3*6*4*3*4*3 = 2,592 threads: keep a spread of 153 plus the plain one.
const picked = threads.filter((_, i) => i % 17 === 0).map((t) => ({ ...base, ...t }));
const c = (type, extra = {}) => ({ type, commandId: "c1", threadId: "t1", ...extra });
const commands = [
  { command: c("thread.archive") }, { command: c("thread.unarchive") },
  { command: c("thread.settle") }, { command: c("thread.settle", { settledAt: B }) }, { command: c("thread.settle", { settledAt: null }) },
  { command: c("thread.unsettle") }, { command: c("thread.unsettle", { restoreUnsettledAt: B }), restored: B }, { command: c("thread.unsettle", { restoreUnsettledAt: null }), restored: null },
  { command: c("thread.auto-settle.set", { enabled: true }) }, { command: c("thread.auto-settle.set", { enabled: false }) },
  { command: c("thread.pin") }, { command: c("thread.pin", { orderKey: "k9" }) }, { command: c("thread.unpin") },
  { command: c("thread.pin.reorder", { orderKey: "k1" }) }, { command: c("thread.pin.reorder", { orderKey: "k2" }) }, { command: c("thread.active.reorder", { orderKey: "z" }) },
  { command: c("thread.tool-overrides.set", { toolOverrides: { y: 2 } }) }, { command: c("thread.tool-overrides.set", { toolOverrides: null }) },
  { command: c("thread.tag.set", { tag: "a", tagged: true }) }, { command: c("thread.tag.set", { tag: "n", tagged: true }) }, { command: c("thread.tag.set", { tag: "a", tagged: false }) }, { command: c("thread.tag.set", { tag: "n", tagged: false }) },
  { command: c("thread.mark-unread"), visitedAt: B }, { command: c("thread.mark-unread"), visitedAt: A },
  { command: c("thread.runtime-mode.set", { runtimeMode: "approval-required" }) }, { command: c("thread.interaction-mode.set", { interactionMode: "plan" }) },
  { command: c("thread.model-selection.set", { modelSelection: { instanceId: "codex", model: "m" } }) }, { command: c("thread.model-selection.set", { modelSelection: { instanceId: "claude", model: "m" } }) },
  { command: c("provider.switch", { modelSelection: { instanceId: "codex", model: "m" } }) },
];
const cases = [];
for (const thread of picked) for (const { command, ...extra } of commands) cases.push({ command, thread, now: NOW, ...extra });
const results = run(cases);
cases.forEach((x, i) => (x.result = results[i]));
console.log(`${cases.length} cases over ${picked.length} threads, ${new Set(results.map((r) => r.eventType)).size} event types`);
const file = join(mkdtempSync(join(tmpdir(), "t3-thread-upd-")), "oracle.json");
writeFileSync(file, JSON.stringify(cases));
execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "thread_updates_match_original", "--", "--ignored", "--nocapture"], { stdio: "inherit", env: { ...process.env, T3_THREAD_UPDATE_ORACLE: file } });
void NOW_ISO;
