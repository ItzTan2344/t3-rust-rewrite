// Differential check of app/src/project_commands.rs against the original planProjectCommand.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-project-commands.mjs
// Needs scripts/oracle-src copied into the checkout (see scripts/oracle-src/README.md).
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { run } from "../../apps/server/src/orchestration-v2/projectCommandOracle.ts";

const T = "2020-01-01T00:00:00.000Z";
const row = (o = {}) => ({ projectId: "p1", title: "T", hasCustomTitle: false, workspaceRoot: "/w", defaultModelSelection: null, defaultThreadEnvMode: null, autoPull: false, faviconPath: null, projectIcon: null, scripts: [], trackedFolders: [], pinnedAt: null, archivedAt: null, createdAt: T, updatedAt: T, deletedAt: null, ...o });
const sel = { instanceId: "codex", model: "gpt-5" };
const script = (id) => ({ id, name: id, command: "x", icon: "play", runOnWorktreeCreate: false });
const ids = ["a", "build", "0x", "-bad", "A", "has.dot", "a b", "", "x".repeat(24), "x".repeat(25), "é", "a\n", "ok-1", "日本", "a-", "run"];
const monos = ["AB", "ABC", "日本", "👨‍👩‍👧", "👨‍👩‍👧x", "क्ष", "क्षत", "ᨠ᩠ᨠx", "ᨠ᩠ᨠᨠ᩠ᨠ", "ᨠ᩠ᨠᨠ᩠ᨠᨠ᩠ᨠ", "ᨠ᩠ᨠ", "ᨠ᩠\u200Dᨠᨠ", "éx", "🇻🇳🇻🇳", "🇻🇳", "", "ß", "a\r\nb"];
const base = { commandId: "c1", projectId: "p1" };
const states = [
  { project: null, owner: null },
  { project: row(), owner: null },
  { project: row({ deletedAt: T }), owner: null },
  { project: row({ pinnedAt: T, archivedAt: "2021-01-01T00:00:00.000Z" }), owner: row() },
  { project: row({ scripts: [script("BAD id")] }), owner: row({ projectId: "p2" }) },
  { project: null, owner: row({ projectId: "p2", workspaceRoot: "/w" }) },
  { project: null, owner: row({ projectId: "p1" }) },
];
const commands = [];
const create = (extra) => ({ type: "project.create", ...base, title: "Hi", workspaceRoot: "/w", ...extra });
commands.push(create({}), create({ defaultModelSelection: null }), create({ defaultModelSelection: sel }), create({ trackedFolders: [] }), create({ trackedFolders: [{ path: "/a" }] }), create({ scripts: [] }));
for (const id of ids) commands.push(create({ scripts: [script(id)] }), create({ scripts: [script("ok"), script(id)] }));
const upd = (extra) => ({ type: "project.meta.update", ...base, ...extra });
commands.push(upd({}), upd({ title: "N" }), upd({ workspaceRoot: "/z" }), upd({ defaultModelSelection: null }), upd({ defaultThreadEnvMode: "worktree" }), upd({ defaultThreadEnvMode: null }), upd({ autoPull: true }), upd({ faviconPath: null }), upd({ faviconPath: "f.png" }), upd({ scripts: [] }), upd({ trackedFolders: [] }), upd({ pinned: true }), upd({ pinned: false }), upd({ archived: true }), upd({ archived: false }), upd({ pinned: true, archived: true, title: "x" }), upd({ projectIcon: null }), upd({ projectIcon: { kind: "image", url: "https://e.com/a.png" } }));
for (const id of ids) commands.push(upd({ scripts: [script(id)] }));
commands.push(upd({ scripts: [script("BAD id")] }), upd({ scripts: [script("BAD id"), script("new id")] }));
for (const text of monos) commands.push(upd({ projectIcon: { kind: "monogram", text, color: "blue" } }));
commands.push({ type: "project.delete", ...base });
const cases = [];
let n = 0;
for (const state of states) for (const command of commands) cases.push({ command, ...state, eventId: `ev${n++}`, now: 1_700_000_000_123 + n });
const results = run(cases);
cases.forEach((c, i) => (c.result = results[i]));
const kinds = { ok: results.filter((r) => r.ok).length, err: results.filter((r) => r.err).length };
console.log(`${cases.length} cases: ${kinds.ok} events, ${kinds.err} rejections`);
const dir = mkdtempSync(join(tmpdir(), "t3-project-cmd-"));
const file = join(dir, "oracle.json");
writeFileSync(file, JSON.stringify(cases));
execFileSync("cargo", ["test", "--release", "--quiet", "--manifest-path", join(import.meta.dirname, "../app/Cargo.toml"), "project_commands_match_original", "--", "--ignored", "--nocapture"], { stdio: "inherit", env: { ...process.env, T3_PROJECT_CMD_ORACLE: file } });
