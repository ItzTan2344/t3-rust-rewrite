// Compares rankThreads and rankMessageMatches on lists of 64 to 400 items, original vs Rust.
// Usage: node rust/palettesearch-rs/scripts/check-long-sorts.mjs [nan]
import { createRequire } from "node:module";
import * as E from "../../../packages/shared/src/paletteSearchEntry.ts";
const R = createRequire(import.meta.url)("../index.cjs");
const withNaN = process.argv[2] === "nan";
const NOW = Date.parse("2026-12-08T10:00:00.000Z");
let seed = 11;
const rand = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
const pick = (l) => l[Math.floor(rand() * l.length)];
const words = ["fix", "sidebar", "rust", "port", "lakebed", "perf", "cafe", "model", "mode", "trust", "the", "github", "t3code", "server"];
const title = () => Array.from({ length: 1 + Math.floor(rand() * 4) }, () => pick(words)).join(" ");
const subject = () => {
  const s = { title: title(), activityAt: rand() < 0.1 ? null : NOW - Math.floor(rand() * 90 * 86400000) };
  if (withNaN && rand() < 0.15) s.activityAt = NaN;
  if (rand() < 0.4) s.projectTitle = pick(["lakebed", "t3code", "rust port"]);
  if (rand() < 0.3) s.branch = "t3/" + pick(words);
  if (rand() < 0.4) s.opens = { openedAt: NOW - Math.floor(rand() * 30 * 86400000), score: 1 + rand() * 5, picks: rand() < 0.3 ? [{ query: pick(words), at: NOW - 86400000 }] : [] };
  if (rand() < 0.2) s.settled = true;
  if (rand() < 0.1) s.pinned = true;
  return s;
};
let runs = 0, diffs = 0;
for (let round = 0; round < 300; round++) {
  const n = 64 + Math.floor(rand() * 336);
  const subjects = Array.from({ length: n }, subject);
  const q = pick(words) + (rand() < 0.4 ? " " + pick(words) : "");
  const a = JSON.stringify(E.rankThreads(q, subjects, NOW, true).map((r) => r.index));
  const b = JSON.stringify(R.rankThreads(q, subjects, NOW, true).map((r) => r.index));
  runs++; if (a !== b) diffs++;
  const hits = subjects.map((s) => ({ subject: s, source: pick(["user", "assistant"]), quality: pick([0.3, 0.8, 1, 1.1, 1.25]), hits: 1 + Math.floor(rand() * 5), messageCreatedAt: new Date(NOW - Math.floor(rand() * 9e9)).toISOString() }));
  const c = JSON.stringify(E.rankMessageMatches(hits, q, NOW, true, false));
  const d = JSON.stringify(R.rankMessageMatches(hits, q, NOW, true, false));
  runs++; if (c !== d) diffs++;
}
console.log(`${withNaN ? "with NaN" : "finite"}: ${runs - diffs}/${runs} rankings identical`);
