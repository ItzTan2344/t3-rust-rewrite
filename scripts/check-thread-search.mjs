// Differential check of the front door's message search (app/src/thread_search.rs) against the
// original ThreadSearch.search on the same seeded database, with and without the FTS5 index.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-thread-search.mjs
// Needs the scaffold file apps/server/src/orchestration-v2/threadSearchOracle.ts (rust/scripts/oracle-src).
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { searchAll, seed } from "../../apps/server/src/orchestration-v2/threadSearchOracle.ts";

const ATTACHMENT_ONLY =
  "[User attached one or more files without additional text. Respond using the conversation context and the attached files.]";

// Seeded so every run builds the same corpus.
let state = 0x7e57;
const rand = (n) => ((state = (state * 1103515245 + 12345) & 0x7fffffff), state % n);
const pick = (list) => list[rand(list.length)];

const texts = [
  "Rust port of the search server", "the rust compiler is fast", "Trust the process", "rustacean notes",
  "RUST in capitals", "rust-analyzer crashed", "a rust b", "fix the sidebar collapse",
  "fix sidebar now", "the sidebar needs a fix", "fix   the   sidebar", "sidebar fix",
  "parser.tsx parses tokens", "index.ts parser", "ThreadSearchService before shipping",
  "café au lait", "the cafe is open", "Café Tools", "résumé builder", "résumé with marks",
  "naïve bayes", "naive approach", "fermée", "fermee", "Łódź trip", "lodz", "Việt Nam", "ẹ́ letter",
  "ОШИБКА сервера", "ошибка клиента", "Ωμέγα ΟΔΟΣ", "日本語の検索", "日本 travel", "中文搜索功能",
  "한국어 검색", "한국 news", "ภาษาไทยดี", "किताबें पढ़ना", "straße", "STRASSE", "İstanbul ışık",
  "Julius’s branch", "julius's branch", "don’t stop", "don't stop", "ok go", "a b c", "é è ê",
  "ß rules", "**bold rust** and `code rust`", "see [the docs](https://example.test/a_(b)) for rust",
  "open [\\_\\_init\\_\\_.py](/work/p/__init__.py) please", "![diagram](<my image.png>) rust",
  "Run it with https://relay.test/v1/hooks/0123456789abcdef/scheduled-task:7f3a9c1e/whk_secretvalue",
  "webhook https://x.test/api/hooks/abc/tok_123 done", ATTACHMENT_ONLY, `Ultrathink:\n${ATTACHMENT_ONLY}`,
  `ultrathink:  ${ATTACHMENT_ONLY}`, "Ultrathink: rust deeply", 'he said "quoted rust" twice',
  "glob * star ? and [bracket] rust", "100% sure", "under_score name", "emoji 👨‍👩‍👧‍👦 rust family",
  "🇫🇷 flag rust", "tab\tseparated\trust", "line\r\nbreak rust", "nvme sidebar perf", "lakebed perf box",
  `${"word ".repeat(120)}deep rust match ${"tail ".repeat(60)}`,
  `${"日本語".repeat(90)} rust ${"🇫🇷".repeat(40)}`, "x", "",
];

const projects = [{ id: "p-main" }, { id: "p-other" }, { id: "p-gone", deleted: true }];
const threads = [];
for (let i = 0; i < 24; i++) {
  threads.push({ id: `t-${i}`, projectId: i % 3 === 2 ? "p-other" : "p-main", title: `Thread ${i}` });
}
threads.push(
  { id: "t-archived", projectId: "p-main", archived: true },
  { id: "t-deleted", projectId: "p-main", deleted: true },
  { id: "t-subagent", projectId: "p-main", subagentOf: "t-0" },
  { id: "t-side", projectId: "p-main", sideChatOf: "t-0" },
  { id: "t-workflow", projectId: "p-main", workflowStep: true },
  { id: "t-delegated", projectId: "p-main", delegated: true },
  { id: "t-departed", projectId: "p-main", departed: true },
  { id: "t-orphan", projectId: "p-gone" },
  { id: "t-agent", projectId: "p-main", createdBy: "agent" },
  { id: "t-settled", projectId: "p-main", patch: { settledOverride: "settled", settledAt: "2026-09-27T00:30:00.000Z" } },
  { id: "t-pinned", projectId: "p-main", patch: { pinnedAt: "2026-09-27T00:10:00.000Z" } },
  { id: "t-opened", projectId: "p-main", patch: { opens: { openedAt: Date.now() - 3_600_000, score: 4, picks: [{ query: "rust", at: Date.now() - 7_200_000 }, { query: "sidebar", at: Date.now() - 86_400_000 }] } } },
  { id: "t-opened-bad", projectId: "p-main", patch: { opens: { openedAt: "soon", score: -1, picks: [] } } },
  { id: "t-runs", projectId: "p-main" },
);

// Older settled threads (searchOlderSettled): titles, branches, pull requests and picks to rank.
const prLink = (number, { repository = "acme/rocket", host = "github.com", url, source = "manual", linkedAt = "2026-09-20T00:00:00.000Z", title, updatedAt } = {}) => ({
  host, repository, number, url: url ?? `https://${host}/${repository}/pull/${number}`, source, linkedAt,
  snapshot: title === undefined ? null : {
    state: "open", title, headBranch: "feature/x", baseBranch: "main", isDraft: false,
    updatedAt: updatedAt ?? null, syncedAt: "2026-09-26T00:00:00.000Z",
  },
  stack: null,
});
const linked = (number, repository = "acme/rocket", url) =>
  ({ projectId: "p-main", repository, number, url: url ?? `https://github.com/${repository}/pull/${number}` });
const oldTitles = [
  "Rust parser cleanup", "rust sidebar regression", "Fix sidebar collapse", "Café menu polish",
  "Trusting the compiler", "Sidebar perf on nvme", "Deploy rocket rust build", "Untitled",
  "Rocket launch checklist", "rust rust rust", "Résumé export", "日本語 rust 検索",
];
oldTitles.forEach((title, i) => {
  const patch = {
    settledOverride: "settled",
    settledAt: new Date(Date.UTC(2026, 8, 27, 0, 3 + i * 4)).toISOString(),
    branch: i % 3 === 0 ? `feature/rust-${i}` : i % 3 === 1 ? null : "fix/sidebar",
  };
  if (i % 4 === 0) patch.pullRequests = [
    prLink(100 + i, { title: `Rust PR ${i}`, updatedAt: "2026-09-25T00:00:00.000Z" }),
    prLink(200 + i, { title: "Sidebar layout", linkedAt: "2026-09-26T00:00:00.000Z" }),
    prLink(300 + i, { title: "Hidden stack rust", source: "stack-dismissed" }),
    prLink(400 + i, { title: "Fourth title rust", updatedAt: "2026-09-01T00:00:00.000Z" }),
    prLink(500 + i, { repository: "Acme/Rocket", url: `https://github.com/acme/rocket/pull/${500 + i}/files` }),
  ];
  if (i % 4 === 0) patch.branchPullRequest = linked(500 + i);
  // With pullRequests present: an implicit legacy link alone sends the shell to the original.
  if (i % 4 === 1) Object.assign(patch, { pullRequests: [], linkedPullRequest: linked(600 + i, "other/repo") });
  if (i % 4 === 2) patch.branchPullRequest = linked(700 + i, "acme/rocket", `https://gitlab.test:8443/acme/rocket/-/merge_requests/${700 + i}`);
  if (i % 5 === 0) patch.opens = { openedAt: Date.now() - 600_000 * (i + 1), score: i, picks: [{ query: "rust", at: Date.now() - 60_000 * i }] };
  if (i === 7) patch.pinnedAt = "2026-09-27T00:10:00.000Z";
  threads.push({ id: `t-old-${i}`, projectId: i % 3 === 2 ? "p-other" : "p-main", title, createdBy: i === 5 ? "agent" : "user", patch });
});
threads.push(
  { id: "t-old-archived", projectId: "p-main", title: "Rust archived old", archived: true, patch: { settledOverride: "settled", settledAt: "2026-09-27T00:02:00.000Z" } },
  { id: "t-old-gone", projectId: "p-gone", title: "Rust gone project", patch: { settledOverride: "settled", settledAt: "2026-09-27T00:02:00.000Z" } },
  { id: "t-old-sub", projectId: "p-main", title: "Rust subagent old", subagentOf: "t-0", patch: { settledOverride: "settled", settledAt: "2026-09-27T00:02:00.000Z" } },
  { id: "t-old-unsettled", projectId: "p-main", title: "Rust settledAt only", patch: { settledAt: "2026-09-27T00:02:00.000Z" } },
  // Not a ThreadPullRequestLink: the original fails any search whose candidates include it.
  { id: "t-old-bad", projectId: "p-other", title: "Rust bad link", patch: { settledOverride: "settled", settledAt: "2026-09-27T23:00:00.000Z", pullRequests: [{ number: 0 }] } },
);

const messages = [];
let n = 0;
for (const thread of threads.filter((t) => t.id !== "t-runs")) {
  const count = 3 + rand(14);
  for (let i = 0; i < count; i++) {
    const role = pick(["user", "assistant", "assistant", "user", "system"]);
    const message = {
      threadId: thread.id,
      id: rand(25) === 0 ? `async-answer:${n}` : `m-${n}`,
      role,
      text: pick(texts),
      minute: 1 + rand(50),
    };
    if (rand(15) === 0) message.streaming = true;
    if (role === "user" && rand(10) === 0) message.createdBy = "agent";
    if (role === "user" && rand(12) === 0) message.scheduledTaskId = "task-1";
    messages.push(message);
    n++;
  }
}
// Runs: what a rolled-back or cancelled turn hides, and what a cancelled turn still shows.
const runs = [
  { id: "run-rolled", threadId: "t-runs", status: "rolled_back" },
  { id: "run-cancel-empty", threadId: "t-runs", status: "cancelled" },
  { id: "run-cancel-shown", threadId: "t-runs", status: "cancelled" },
  { id: "run-cancel-queued", threadId: "t-runs", status: "cancelled" },
  { id: "run-cancel-started", threadId: "t-runs", status: "cancelled", startedAt: "2026-09-27T00:05:00.000Z" },
  { id: "run-done", threadId: "t-runs", status: "completed" },
];
const turnItems = [
  { id: "i-shown", threadId: "t-runs", runId: "run-cancel-shown", type: "user_message", messageId: "r-shown" },
  { id: "i-queued", threadId: "t-runs", runId: "run-cancel-queued", type: "user_message", messageId: "r-queued", inputIntent: "queued_turn" },
  { id: "i-started", threadId: "t-runs", runId: "run-cancel-started", type: "user_message", messageId: "r-started", inputIntent: "queued_turn" },
];
for (const [id, runId] of [
  ["r-rolled", "run-rolled"], ["r-empty", "run-cancel-empty"], ["r-shown", "run-cancel-shown"],
  ["r-queued", "run-cancel-queued"], ["r-started", "run-cancel-started"], ["r-done", "run-done"],
]) {
  messages.push({ threadId: "t-runs", id, role: "user", text: `kestrel ${id} rust`, minute: 5, runId });
}

const queries = [
  "rust", "Rust", "RUST", "rus", "ru", "trust", "rust compiler", '"rust compiler"', '"the rust"',
  "fix sidebar", '"fix sidebar"', '"fix the sidebar"', "“fix sidebar”", "sidebar fix", "the sidebar",
  "parser", ".ts", "index.ts", "ThreadSearchService", "threadsearchservice", "café", "cafe", "CAFE",
  "résumé", "resume", "naïve", "naive", "fermée", "fermee", "Łódź", "lodz", "viet", "Việt", "ẹ",
  "ОШИБКА", "ошибка", "Ωμέγα", "οδος", "日本語", "日本", "検索", "中文", "한국어", "한국", "ภาษา",
  "किताबें", "straße", "strasse", "İstanbul", "istanbul", "Julius’s", "julius's", "don't", "don’t",
  "ok go", "a b", "é è", "ß rules", "bold rust", "code rust", "the docs", "__init__.py", "init",
  "diagram", "whk_secretvalue", "scheduled-task", "withheld", "tok_123", "attached", "ultrathink",
  "deeply", "quoted rust", '"quoted rust"', 'said "quoted', "star ?", "[bracket]", "glob *", "100%",
  "under_score", "family", "flag rust", "separated", "break rust", "nvme s", "lakebed perf",
  "deep rust match", "tail", "kestrel", "kestrel r-shown", "r-started", "zzz nothing", "  rust  ",
];
const requests = queries.flatMap((query) => {
  const trimmed = query.trim();
  if (trimmed.length < 2) return [];
  return [
    { query: trimmed },
    ...(rand(3) === 0 ? [{ query: trimmed, limit: 1 + rand(5) }] : []),
    ...(rand(4) === 0 ? [{ query: trimmed, projectIds: [pick(["p-main", "p-other", "p-gone"])] }] : []),
  ];
});
requests.push({ query: "rust", projectIds: [] }, { query: "rust", projectIds: ["p-main", "p-other"] });
const befores = ["2026-09-27T00:20:00.000Z", "2026-09-27T12:00:00.000Z", "2026-09-28T00:00:00.000Z", "2026-01-01T00:00:00.000Z"];
for (const query of [
  "rust", "Rust parser", "sidebar", "fix sidebar", "café", "cafe", "trust", "rocket", "#100", "acme/rocket#500",
  "https://github.com/acme/rocket/pull/500/files", "Fourth title", "Hidden stack", "Rust PR 4", "layout",
  "feature/rust", "p-main", "p-other", "laptop", "日本語", "zzz nothing", "untitled", "rust rust", "kestrel",
  "702", "gitlab", "other/repo#609", "resume",
]) {
  requests.push({ query, olderSettledBefore: befores[1] });
  requests.push({ query, olderSettledBefore: pick(befores), ...(rand(2) === 0 ? { limit: 1 + rand(10) } : {}) });
  if (rand(3) === 0) requests.push({ query, olderSettledBefore: befores[1], titlesOnly: true });
  if (rand(3) === 0) requests.push({ query, olderSettledBefore: befores[1], projectIds: [pick(["p-main", "p-other", "p-gone"])] });
  if (rand(4) === 0) requests.push({ query, olderSettledBefore: befores[1], environmentLabel: "Laptop" });
}
requests.push(
  { query: "laptop", olderSettledBefore: befores[1], environmentLabel: "Work Laptop" },
  { query: "rust", titlesOnly: true },
  { query: "rust", olderSettledBefore: befores[1], projectIds: [] },
);

const dir = mkdtempSync(join(tmpdir(), "t3-search-check-"));
try {
  const cases = [];
  for (const dropIndex of [false, true]) {
    const db = join(dir, dropIndex ? "scan.sqlite" : "indexed.sqlite");
    await seed(db, { projects, threads, messages, runs, turnItems, dropIndex });
    const results = await searchAll(db, requests);
    results.forEach((answer, i) => cases.push({ db, request: requests[i], ...answer }));
  }
  const oracle = join(dir, "oracle.json");
  writeFileSync(oracle, JSON.stringify({ cases }));
  const errors = cases.filter((c) => c.error !== undefined).length;
  console.log(`${cases.length} searches recorded (${errors} errors), ${messages.length} messages`);
  execFileSync(
    "cargo",
    ["test", "--quiet", "--manifest-path", resolve(import.meta.dirname, "../app/Cargo.toml"),
      "thread_search_matches_original", "--", "--ignored", "--nocapture"],
    { stdio: "inherit", env: { ...process.env, T3_SEARCH_ORACLE: oracle } },
  );
} finally {
  if (!process.env.T3_SEARCH_KEEP) rmSync(dir, { recursive: true, force: true });
}
