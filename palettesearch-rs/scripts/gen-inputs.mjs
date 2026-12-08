// Writes inputs.jsonl: real-shaped queries, titles and messages for `record --inputs`.
// Usage: node rust/palettesearch-rs/scripts/gen-inputs.mjs
import { writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { foldSearchQuery } from "../../../packages/shared/src/paletteSearch.ts";

const DAY = 86_400_000;
const NOW = Date.parse("2026-12-08T10:00:00.000Z");

const queries = [
  "rust", "Rust", "rus", "ru", "r", "", "   ", "fix sidebar", '"fix sidebar"', "'fix sidebar'",
  "“fix sidebar”", '"fix  the sidebar"', "fix the sidebar", "the", "the a", "vscode", "VS Code",
  "githbu", "srv", "cron", "t3c", "t3code", "t3 connect", "t3/connect", "t3-abcd", "connect t3-abcd1234",
  "pr 12", "PR #12", "pull request 22889", "#12", "12", "pull 7", "github.com/acme/app/pull/22889",
  "https://github.com/acme/app/pull/22889/files", "0b1f2e3d-1234", "thread-0b1f2e3d",
  "café", "cafe", "Café", "résumé", "resume", "naïve", "ﬁle", "straße", "STRASSE", "İstanbul",
  "ışık", "Łódź", "lodz", "søren", "Ωμέγα", "ΟΔΟΣ", "οδος", "किताब", "किताबें", "शक्ति", "ภาษาไทย",
  "日本語", "日本", "検索", "한국어", "한국", "中文搜索", "😀", "⚠️ warn", "JSONSchema", "json schema",
  "Julius’s", "julius's", "don't", "don’t", ".ts", "index.ts", "parser", "#", "##", '"', '""', '"a"',
  '"ab"', "nvme s", "lakebed perf", "lakebed", "perf", "fts", "drafts", "mode", "model", "7cafe52",
  "cafe52bb8", "0000", "éditeur", "Éditeur", "ẹ́", "ОШИБКА", "ошибка", "fermée", "fermee",
  "a b c d e f", "fix   sidebar  ", "\tfix\nsidebar", "*.rs", "[x]", "x?", "q(1)", "\\path",
];

const titles = [
  "Fix sidebar collapse", "Fix the sidebar", "fix sidebar", "Rust port of the server", "Trust issues",
  "New thread", "VS Code extension", "GitHub actions", "githbu typo", "serve cron jobs", "Cron schedule",
  "T3 Code connect", "t3code release", "JSONSchema validator", "Café Tools", "CaféTools",
  "Résumé builder", "naïve bayes", "Łódź trip", "Søren's notes", "Ωμέγα ΟΔΟΣ", "किताबें पढ़ना",
  "शक्‍ति", "ภาษาไทยดี", "日本語の検索", "한국어 검색", "中文搜索功能", "😀 smile", "⚠️ warning",
  "Julius’s branch", "index.ts parser", "parser.tsx", "model mode", "drafts folder", "commit 7cafe52bb8",
  "lakebed", "İstanbul ışık", "Straße", "ﬁle handling", "ОШИБКА сервера", "fermée", "a", "",
  "pull request 22889", "#12 fix", "Fix   sidebar\nnow",
];

const branches = [null, "t3/connect-relay", "t3code/sidebar", "t3-0b1f2e3d", "t3-0b1f2e3", "feature/rust-port",
  "fix/sidebar", "main", "t3/", "julius/perf"];
const projects = [null, "lakebed", "t3code", "Rust Port", "Café", "日本語"];
const environments = [null, "Laptop", "lakebed perf box"];

const texts = [
  "We should fix the sidebar today.", "fix\n   the sidebar", "fix sidebar", "Fix   Sidebar now",
  "The Rust port is done. rust rust", "Trust the process", "rustacean", "This mentions RUST once",
  "Café open late", "Café open", "cafeteria menu", "commit 7cafe52bb8 broke it", "7CAFE52 sha",
  "résumé.pdf and résumé", "naïve approach", "Łódź and lodz", "Søren", "ΟΔΟΣ οδός",
  "किताबें पढ़ो", "शक्‍ति", "ภาษาไทยดีมาก", "日本語の検索です", "한국어 검색", "中文搜索功能很好",
  "😀😀 smile", "⚠️ warning here", "Julius’s code and julius's", "don’t do it", "index.ts and parser.tsx",
  "model of the mode", "drafts with fts", "nvme stuff s", "lakebed perf numbers",
  "lakebed ".repeat(10) + "and finally the perf results", "JSONSchema and json schema",
  "éditeur Éditeur", "İstanbul", "ОШИБКА", "fermée la porte", "0000 0000 00000000",
  "[link text](https://example.com) here", "a".repeat(300) + " rust " + "b".repeat(300),
  "  leading  and   trailing  ", "x?y q(1) \\path *.rs [x]", "",
];

const iso = (ms) => new Date(ms).toISOString();
let seed = 7;
const rand = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
const pick = (list) => list[Math.floor(rand() * list.length)];

function subject(i) {
  const s = { title: titles[i % titles.length], activityAt: rand() < 0.2 ? null : NOW - Math.floor(rand() * 60 * DAY) };
  if (rand() < 0.5) s.id = `thread-${(i * 2654435761 >>> 0).toString(16).padStart(8, "0")}`;
  const b = pick(branches);
  if (b !== null || rand() < 0.3) s.branch = b;
  const p = pick(projects);
  if (p !== null || rand() < 0.3) s.projectTitle = p;
  const e = pick(environments);
  if (e !== null) s.environmentLabel = e;
  if (rand() < 0.4) {
    s.pullRequests = [{ number: pick([12, 7, 22889, 2288, 101]), title: rand() < 0.7 ? pick(["perf: faster lakebed", "Fix sidebar", "Rust port", null]) : undefined,
      references: rand() < 0.6 ? ["https://github.com/acme/app/pull/22889", "acme/app#22889"] : undefined }];
    for (const pr of s.pullRequests) for (const k of Object.keys(pr)) if (pr[k] === undefined) delete pr[k];
  }
  if (rand() < 0.5) {
    const openedAt = NOW - Math.floor(rand() * 30 * DAY);
    s.opens = { openedAt, score: 1 + rand() * 6, picks: [] };
    if (rand() < 0.4) s.opens.scoredAt = openedAt - Math.floor(rand() * DAY);
    const n = Math.floor(rand() * 3);
    for (let k = 0; k < n; k++) s.opens.picks.push({ query: pick(["rust", "fix", "fix sidebar", "lakebed", "caf", "t3"]), at: NOW - Math.floor(rand() * 30 * DAY) });
  } else if (rand() < 0.3) s.opens = null;
  if (rand() < 0.2) s.untouchedAutomated = rand() < 0.5;
  if (rand() < 0.3) s.settled = rand() < 0.5;
  if (rand() < 0.3) s.pinned = rand() < 0.5;
  return s;
}

const lines = [];
const add = (fn, args) => lines.push(JSON.stringify({ fn, args }));
for (const q of queries) {
  add("foldSearchQuery", [q]);
  add("messageSearchTokens", [q]);
  add("pickedQuery", [q]);
  add("pickedQuery", [q.repeat(12)]);
}
for (const q of queries) for (const t of texts) add("messageMatch", [q, t]);
for (const t of titles) for (const q of queries) add("messageMatch", [q, t]);

const subjects = Array.from({ length: 60 }, (_, i) => subject(i));
for (const q of queries) {
  const nq = foldSearchQuery(q);
  for (const s of subjects.slice(0, 24)) {
    add("scoreThreadSearch", [nq, s, NOW, false, true]);
    add("scoreThreadSearch", [nq, s, NOW, true, false]);
  }
  for (const s of subjects.slice(24, 40)) add("scoreThreadSearch", [nq, s, NOW, rand() < 0.5, rand() < 0.5]);
}
for (const q of queries) {
  add("rankThreads", [foldSearchQuery(q), subjects, NOW, true]);
  add("rankThreads", [foldSearchQuery(q), subjects.slice(0, 15), NOW, false]);
  const hits = subjects.slice(0, 25).map((s, i) => {
    const h = { subject: i % 9 === 0 ? null : s };
    if (rand() < 0.8) h.source = rand() < 0.5 ? "user" : "assistant";
    if (rand() < 0.8) h.quality = pick([0.3, 0.8, 1, 1.1, 1.25, 1.05]);
    if (rand() < 0.8) h.hits = 1 + Math.floor(rand() * 20);
    if (rand() < 0.8) h.messageCreatedAt = rand() < 0.2 ? null : iso(NOW - Math.floor(rand() * 90 * DAY));
    return h;
  });
  add("rankMessageMatches", [hits, foldSearchQuery(q), NOW, true, false]);
  add("rankMessageMatches", [hits, foldSearchQuery(q), NOW, false, true]);
}
const prevs = [null, { openedAt: NOW - DAY, score: 2.5, picks: [] }, { openedAt: NOW - 60_000, scoredAt: NOW - 120_000, score: 3, picks: [{ query: "rust", at: NOW - DAY }] },
  { openedAt: NOW + 1000, score: 1, picks: [{ query: "a", at: NOW - 30 * DAY }, { query: "b", at: NOW - 2 * DAY }, { query: "c", at: NOW - 3 * DAY }] }];
for (const p of prevs) for (const at of [NOW, NOW - 300_000, NOW + 20 * 60_000, NOW - 2 * DAY]) for (const q of [null, "", "Rust", "fix sidebar", "b", "日本語😀".repeat(8)]) add("recordThreadOpen", [p, at, q]);

// Paths the generated cases miss: accents inside an exact title phrase, a phrase found again
// past a non-word hit, a far short word, a project-only hint, joined words at the first word.
for (const [q, t] of [
  ['"resume builder"', "résumé builder"], ['"resume builder"', "Résumé́ builder notes"],
  ["inth", "in thread"], ["inth", "go in thread"], ["gomod", "go mod tidy"], ["t3co", "t3 code"],
]) {
  add("scoreThreadSearch", [foldSearchQuery(q), { title: t, activityAt: NOW }, NOW, false, false]);
  add("scoreThreadSearch", [foldSearchQuery(q), { title: t, activityAt: NOW }, NOW, true, false]);
  add("messageMatch", [q, t]);
}
for (const [q, t] of [
  ["fix sidebar", "xfix sidebar then fix sidebar"], ["fix sidebar", "prefix sidebar, fix sidebarx, fix sidebar"],
  ['"fix sidebar"', "suffix sidebar and fix  sidebar"], ["lakebed perf s", "s " + "x".repeat(80) + " lakebed perf"],
  ["lakebed perf s", "lakebed " + "y".repeat(90) + " perf s"], ["cafe open", "Café open and cafe opener"],
]) add("messageMatch", [q, t]);
for (const q of ["lakebed laptop", "lakebed perf box", "the lakebed laptop", "laptop rust"]) {
  for (const s of [
    { title: "Unrelated", projectTitle: "lakebed", environmentLabel: "Laptop", activityAt: NOW },
    { title: "Unrelated", projectTitle: "lakebed perf", environmentLabel: "box", activityAt: null },
    { title: "Unrelated", projectTitle: "lakebed", activityAt: null, branch: "rust" },
  ]) add("scoreThreadSearch", [foldSearchQuery(q), s, NOW, false, true]);
}

writeFileSync(resolve(import.meta.dirname, "../inputs.jsonl"), lines.join("\n") + "\n");
console.log("wrote", lines.length, "inputs");
