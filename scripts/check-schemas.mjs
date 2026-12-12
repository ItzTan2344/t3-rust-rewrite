// Differential check of app/src/schema.rs against the contracts: each stored payload is decoded
// with the store's JSON schema and encoded for the wire, by the original and by Rust.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/check-schemas.mjs
// Needs the scaffold file packages/contracts/src/schemaDescriptionEntry.ts (rust/scripts/oracle-src).
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { Arbitrary, Contracts as C, Effect, Schema, ServerSettings } from "../../packages/contracts/src/schemaDescriptionEntry.ts";

// Rust root name: [stored JSON schema, wire schema].
const ROOTS = {
  thread: ["AppThreadJson", "AppThread"],
  run: ["RunJson", "Run"],
  attempt: ["RunAttemptJson", "RunAttempt"],
  node: ["ExecutionNodeJson", "ExecutionNode"],
  subagent: ["SubagentJson", "Subagent"],
  providerSession: ["ProviderSessionJson", "ProviderSession"],
  providerThread: ["ProviderThreadJson", "ProviderThread"],
  providerTurn: ["ProviderTurnJson", "ProviderTurn"],
  runtimeRequest: ["RuntimeRequestJson", "RuntimeRequest"],
  message: ["ConversationMessageJson", "ConversationMessage"],
  plan: ["PlanArtifact", "PlanArtifact"],
  turnItem: ["TurnItemJson", "TurnItem"],
  checkpointScope: ["CheckpointScopeJson", "CheckpointScope"],
  checkpoint: ["CheckpointJson", "Checkpoint"],
  contextHandoff: ["ContextHandoffJson", "ContextHandoff"],
  contextTransfer: ["ContextTransferJson", "ContextTransfer"],
  domainEvent: ["DomainEventJson", "DomainEvent"],
  command: ["Command", "Command"],
  serverSettings: ["ServerSettings", "ServerSettings"],
};
const COUNT = Number(process.env.T3_SCHEMA_COUNT ?? 150);

let state = 0x5eed;
const rand = (n) => ((state = (state * 1103515245 + 12345) & 0x7fffffff), state % n);
const pick = (list) => list[rand(list.length)];

const DATES = [
  "2024-01-02T03:04:05Z", "2024-01-02T03:04:05.123456Z", "2024-01-02", "2024-01-02T03:04:05+07:00",
  "Tue Jan 02 2024 03:04:05 GMT+0000", "2024-01-02 03:04:05", "not a date", "", "+020000-01-01T00:00:00.000Z",
];
const PADS = [" ", " ", "\n\t", "　", "﻿", "​"];

// Every path to a leaf or container, so a mutation can land anywhere in the payload.
function paths(value, at = [], out = []) {
  out.push(at);
  if (value !== null && typeof value === "object")
    for (const key of Object.keys(value)) paths(value[key], [...at, key], out);
  return out;
}
const get = (value, path) => path.reduce((v, k) => v?.[k], value);
function set(value, path, next) {
  if (path.length === 0) return next;
  const parent = get(value, path.slice(0, -1));
  if (next === undefined) {
    if (Array.isArray(parent)) parent.splice(Number(path.at(-1)), 1);
    else delete parent[path.at(-1)];
  } else parent[path.at(-1)] = next;
  return value;
}

function mutate(stored) {
  const copy = structuredClone(stored);
  const all = paths(copy).filter((p) => p.length > 0);
  if (all.length === 0) return copy;
  const path = pick(all);
  const current = get(copy, path);
  switch (rand(9)) {
    case 0: return set(copy, path, undefined);
    case 1: {
      const target = get(copy, path.slice(0, -1));
      if (target && typeof target === "object" && !Array.isArray(target)) target.extraKey = pick([1, "x", null]);
      return copy;
    }
    case 2:
      return typeof current === "string" ? set(copy, path, `${pick(PADS)}${current}${pick(PADS)}`) : copy;
    case 3: return typeof current === "string" ? set(copy, path, pick(DATES)) : copy;
    case 4: return set(copy, path, pick([null, 0, -1, 1.5, "", "x", true, [], {}]));
    case 5: return typeof current === "string" ? set(copy, path, pick(PADS)) : copy;
    case 6: return typeof current === "number" ? set(copy, path, pick([0, 1e21, 2 ** 53, -0.5, 3])) : copy;
    case 7: return Array.isArray(current) ? set(copy, path, [...current, ...current]) : copy;
    default: return copy;
  }
}

// Stored shapes older builds wrote, which the arbitraries never produce.
function legacy(root, stored) {
  const out = [];
  const copy = () => structuredClone(stored);
  if (stored.modelSelection) {
    const a = copy();
    a.modelSelection = { provider: a.modelSelection.instanceId, model: ` ${a.modelSelection.model} `, options: null };
    out.push(a);
    const b = copy();
    b.modelSelection = { ...b.modelSelection, options: { effort: " high ", fast: true, "": "x", n: 3 } };
    out.push(b);
    const c = copy();
    c.modelSelection = { ...c.modelSelection, options: { effort: "high" } };
    out.push(c);
  }
  if (root === "message") {
    for (const source of [
      { kind: "background_task", work: "subagent", childThreadId: " t1 " },
      { kind: "background_task", work: "subagent" },
      { kind: "background_command" },
      { kind: "subagent", childThreadId: "c" },
      { kind: "command" },
      { kind: "brand_new_kind" },
      { kind: "background_task" },
    ]) {
      const m = copy();
      m.notification = { source, outcome: "completed", summary: " done " };
      out.push(m);
    }
  }
  if (root === "thread") {
    const a = copy();
    delete a.settledAt;
    delete a.lastVisitedAt;
    delete a.settledOverride;
    a.tags = 5;
    a.opens = { openedAt: "x" };
    out.push(a);
  }
  return out;
}

const cases = [];
let skipped = 0;
for (const [root, [storedName, wireName]] of Object.entries(ROOTS)) {
  const lookup = (name) => (name === "ServerSettings" ? ServerSettings : C[`OrchestrationV2${name}`]);
  const stored = lookup(storedName);
  const wire = lookup(wireName);
  const encodeStored = Schema.encodeSync(stored);
  const decode = Schema.decodeUnknownSync(Schema.fromJsonString(stored));
  const encodeWire = Schema.encodeSync(Schema.toCodecJson(wire));
  // The whole struct is too wide for Arbitrary to sample (every attempt is discarded), so each
  // field is sampled alone and the i-th samples make the i-th settings.
  const sample = (schema, seed) =>
    Effect.runSync(Arbitrary.sampleEffect(Arbitrary.schema(schema), { count: COUNT, seed }));
  const wellFormed = (v) => JSON.parse(JSON.stringify(v), (_, x) => (typeof x === "string" ? x.toWellFormed() : x));
  const decodeSettings = Schema.decodeUnknownSync(Schema.fromJsonString(ServerSettings));
  // Fields whose schema the description cannot read (gen-schemas.mjs "opaque"): left out of every
  // other row so Rust is compared on the rest.
  const OPAQUE_SETTINGS = ["worktreesDirectory", "projectSettingsOverrides"];
  const values =
    root === "serverSettings"
      ? ServerSettings.ast.propertySignatures
          .map((p, k) => {
            // Arbitrary values that the original cannot decode alone (intervals) are dropped.
            const usable = sample(Schema.make(p.type), 7919 + k).filter((v) => {
              try {
                decodeSettings(JSON.stringify(wellFormed(Schema.encodeSync(ServerSettings)({ [p.name]: v }))));
                return true;
              } catch {
                return false;
              }
            });
            return [p.name, usable];
          })
          .reduce(
            (rows, [name, usable]) =>
              rows.map((row, i) =>
                usable.length === 0 || (OPAQUE_SETTINGS.includes(name) && i % 2 === 1)
                  ? row
                  : { ...row, [name]: usable[i % usable.length] },
              ),
            Array.from({ length: COUNT }, () => ({})),
          )
      : sample(wire, root.length * 7919);
  const inputs = [];
  for (const value of values) {
    let encoded;
    try {
      encoded = JSON.parse(JSON.stringify(encodeStored(value)));
      // A settings object has ~95 string fields, so nearly every sample would carry a lone
      // surrogate and be skipped below; make this root's strings well-formed instead.
      if (root === "serverSettings") encoded = JSON.parse(JSON.stringify(encoded), (_, v) => (typeof v === "string" ? v.toWellFormed() : v));
    } catch {
      continue;
    }
    inputs.push(encoded, mutate(encoded), mutate(mutate(encoded)), ...legacy(root, encoded));
    // One field alone, so a mismatch names the field.
    if (root === "serverSettings")
      for (const [k, v] of Object.entries(encoded)) inputs.push({ [k]: v });
  }
  for (const input of inputs) {
    const text = JSON.stringify(input);
    // serde_json refuses lone surrogates, so Rust sends those payloads to the original.
    if (!JSON.parse(text, (_, v) => (typeof v === "string" && !v.isWellFormed() ? undefined : v)) ||
      /\ud[89a-f][0-9a-f]{2}/i.test(text)) {
      skipped++;
      continue;
    }
    try {
      cases.push({ root, input: text, result: encodeWire(decode(text)) });
    } catch {
      cases.push({ root, input: text });
    }
  }
}

const dir = mkdtempSync(join(tmpdir(), "t3-schema-"));
try {
  const oracle = join(dir, "oracle.json");
  writeFileSync(oracle, JSON.stringify({ cases }));
  const perRoot = {};
  for (const c of cases) (perRoot[c.root] ??= [0, 0])["result" in c ? 0 : 1]++;
  console.log("accepted/refused per root:", JSON.stringify(perRoot));
  console.log(`${cases.length} payloads recorded (${cases.filter((c) => !("result" in c)).length} refused), ${skipped} with lone surrogates skipped`);
  execFileSync(
    "cargo",
    ["test", "--quiet", "--manifest-path", resolve(import.meta.dirname, "../app/Cargo.toml"),
      "schema_matches_original", "--", "--ignored", "--nocapture"],
    { stdio: "inherit", env: { ...process.env, T3_SCHEMA_ORACLE: oracle } },
  );
} finally {
  if (!process.env.T3_SCHEMA_KEEP) rmSync(dir, { recursive: true, force: true });
}
