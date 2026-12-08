// Writes inputs.jsonl: message texts and match offsets that put every snippet cut on hard text.
// Usage: node rust/threadsearch-rs/scripts/gen-inputs.mjs
import { writeFileSync } from "node:fs";
import { resolve } from "node:path";

// Seeded so the recording is repeatable.
let seed = 0x5eed;
const rand = (n) => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff), seed % n);
const pick = (list) => list[rand(list.length)];

const clusters = [
  "é", "ǟ", "👨‍👩‍👧‍👦", "👍🏽", "🇫🇷", "🇺🇸🇯🇵", "🇦", "🏴󠁧󠁢󠁥󠁮󠁧󠁿", "1️⃣", "❤️", "☺︎",
  "‍", "‌", "́", "🏽", "\r\n", "\r", "\n", "\t", " ", "　", " ",
  "क्षि", "शक्‍ति", "स्त्र", "ก็", "ำ", "한국", "각", "日本語", "カタカナ", "ｶﾀｶﾅ",
  "ﬁ", "Ω", "؀١", "क्", "😀", "**", "`", "```", "  ", "x", "word",
];
const words = ["the", "rust", "search", "snippet", "match", "thread", "café", "naïve", "日本", "한국어",
  "**bold**", "`code`", "a", "", "lorem", "ipsum", "dolor", "–", "—", "…"];
const sep = [" ", " ", " ", "  ", "\n", "\r\n", "\t", "", " ", "　"];

const texts = [
  "", "a", " ", "rust", "Replay this turn", "hello world", "   leading space", "trailing   ",
  "**bold** and `code` and ``more``", "line one\r\nline two\r\n\r\nline three",
  "👨‍👩‍👧‍👦 family", "🇫🇷🇩🇪🇮🇹🇪🇸 flags in a row", "éclair", "́ orphan mark",
];
const prose = (n) => Array.from({ length: n }, () => pick(words) + pick(sep)).join("");
for (let i = 0; i < 60; i++) texts.push(prose(5 + rand(150)));
for (let i = 0; i < 80; i++) {
  texts.push(Array.from({ length: 3 + rand(60) }, () => (rand(3) ? pick(words) : pick(clusters)) + pick(sep)).join(""));
}
// Hard clusters exactly at the cuts: the lead (match - 24), the raw end (start + 480) and the shown end (238).
for (const cluster of clusters) {
  for (const pad of [20, 23, 24, 25, 30, 236, 237, 238, 239, 240, 478, 479, 480, 481]) {
    const filler = rand(2) ? "x".repeat(pad) : prose(pad).slice(0, pad).padEnd(pad, "y");
    texts.push(filler + cluster + "match" + " tail".repeat(rand(120)));
    texts.push(cluster.repeat(1 + rand(4)) + filler + cluster + "match" + cluster.repeat(rand(200)));
  }
}
// Long runs of a single cluster kind, which no ASCII neighbour resets.
for (const cluster of ["🇫🇷", "🇦", "👍🏽", "é", "क्ष", "́", "‍", "日"]) {
  texts.push(cluster.repeat(300));
  texts.push("a " + cluster.repeat(300) + " match");
}

const lines = [];
const seen = new Set();
const add = (text, offset) => {
  const line = JSON.stringify({ fn: "buildSearchSnippet", args: [text, offset] });
  if (!seen.has(line)) lines.push(line), seen.add(line);
};
for (const text of texts) {
  const offsets = new Set([0, 1, text.length, Math.max(0, text.length - 1)]);
  const at = text.indexOf("match");
  if (at >= 0) for (let d = -2; d <= 2; d++) offsets.add(Math.max(0, at + d));
  for (let i = 0; i < 6; i++) offsets.add(rand(text.length + 1));
  for (const offset of offsets) add(text, offset);
}
writeFileSync(resolve(import.meta.dirname, "../inputs.jsonl"), lines.join("\n") + "\n");
console.log(`${lines.length} inputs`);
