// rust-anything scaffold (rust/scripts/check-thread-updates.mjs): evaluates the original
// Orchestrator.dispatch's own `updatedThread` and `eventType` switch lines (cut from the source
// text at run time, so the original stays untouched) so app/src/thread_updates.rs can be compared.
// Delete at cut-over.
import { readFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import * as DateTime from "effect/DateTime";

const source = readFileSync(new URL("./Orchestrator.ts", import.meta.url), "utf8");
const cut = (start: RegExp, end: string) => {
  const from = source.search(start);
  if (from < 0) throw new Error(`marker not found: ${start}`);
  const to = source.indexOf(end, from);
  return source.slice(from, to + end.length);
};
const js = (text: string) => stripTypeScriptTypes(text, { mode: "strip" });
const reducer = js(cut(/const updatedThread: OrchestrationV2AppThread = \(\(\) => \{/, "\n    })();"));
const eventType = js(cut(/const eventType = \(\(\) => \{/, "\n    })();"));
const watch = js(cut(/function withPullRequestWatch\(/, "\n}\n"));
const body = `${watch}\n${reducer}\n${eventType}\nreturn { eventType, updatedThread };`;
const params = ["thread", "command", "now", "snoozedUntil", "restoredUnsettledAt", "markUnreadVisitedAt", "workspaceChanged", "DateTime"];
const fn = new Function(...params, body);

export function run(cases: ReadonlyArray<any>) {
  return cases.map((c) => {
    const thread = { ...c.thread };
    if (typeof thread.snoozedUntil === "string") thread.snoozedUntil = DateTime.makeUnsafe(thread.snoozedUntil);
    const restored = "restored" in c ? (c.restored === null ? null : DateTime.makeUnsafe(c.restored)) : undefined;
    const visited = c.visitedAt ? DateTime.makeUnsafe(c.visitedAt) : null;
    const out = fn(thread, c.command, DateTime.makeUnsafe(c.now), null, restored, visited, false, DateTime);
    return { eventType: out.eventType, thread: JSON.parse(JSON.stringify(out.updatedThread)) };
  });
}
