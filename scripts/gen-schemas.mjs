// Describes the stored-payload Effect Schemas of orchestration V2 as plain JSON for the Rust
// interpreter (app/src/schema.rs). Anything this script cannot name exactly becomes `opaque`,
// and the interpreter sends a payload that reaches it back to the original.
// Usage, from the repo root, with Node 26: rust/.node26/node.exe rust/scripts/gen-schemas.mjs
// Needs the scaffold file packages/contracts/src/schemaDescriptionEntry.ts (rust/scaffold).
import { writeFileSync } from "node:fs";
import { resolve } from "node:path";
import {
  ComposerContextRecord,
  Contracts as C,
  Effect,
  ModelSelection,
  OrchestrationMessageContext,
  Option,
  ProviderOptionSelections,
  Schema,
  ServerLifecycleStreamEvent,
} from "../../packages/contracts/src/schemaDescriptionEntry.ts";

const ROOTS = {
  thread: "AppThreadJson",
  run: "RunJson",
  attempt: "RunAttemptJson",
  node: "ExecutionNodeJson",
  subagent: "SubagentJson",
  providerSession: "ProviderSessionJson",
  providerThread: "ProviderThreadJson",
  providerTurn: "ProviderTurnJson",
  runtimeRequest: "RuntimeRequestJson",
  message: "ConversationMessageJson",
  plan: "PlanArtifact",
  turnItem: "TurnItemJson",
  checkpointScope: "CheckpointScopeJson",
  checkpoint: "CheckpointJson",
  contextHandoff: "ContextHandoffJson",
  contextTransfer: "ContextTransferJson",
  domainEvent: "DomainEventJson",
};

const nodes = [];
const ids = new Map();
const opaque = new Map();

const runGetter = (getter, input) => {
  const out = getter.transform(input, {});
  return Effect.isEffect(out) ? Effect.runSync(out) : out;
};
const DEFAULT_SOURCE = /Option\.filter\(o, Predicate\.isNotUndefined\)[\s\S]*mapEager\(defaultValue, Option\.some\)/;
const isDefaultGetter = (g) => g?._tag === "TransformOptionalEffect" && DEFAULT_SOURCE.test(String(g.transform));

const TRIM_PROBES = ["a", " a ", " a　", "﻿a\n", "a\\ ", "​a", "  ", "x y", "\u000ba\u000c"];
const jsTrim = (s) => s.trim();
const asciiTrim = (s) => s.replace(/^[\t\n\v\f\r ]+|[\t\n\v\f\r ]+$/g, "");
function isTrim(t, trim = jsTrim) {
  if (t.decode?._tag !== "TransformEffect" || t.encode?._tag !== "TransformEffect") return false;
  return TRIM_PROBES.every((s) => {
    try {
      return runGetter(t.decode, s) === trim(s) && runGetter(t.encode, s) === trim(s);
    } catch {
      return false;
    }
  });
}

const BLANK_PROBES = [
  ["a", true], [" a ", true], ["", false], [" ", false], [" ", false], ["　\n", false], ["​", true],
];
function classifyCheck(check) {
  if (check._tag !== "Filter") return null;
  const rep = check.annotations?.representation;
  if (rep) {
    switch (rep.id) {
      case "effect/schema/isInt": return { c: "int" };
      case "effect/schema/isFinite": return { c: "finite" };
      case "effect/schema/isGreaterThanOrEqualTo": return { c: "gte", n: rep.payload.minimum };
      case "effect/schema/isLessThanOrEqualTo": return { c: "lte", n: rep.payload.maximum };
      case "effect/schema/isGreaterThan": return { c: "gt", n: rep.payload.exclusiveMinimum };
      case "effect/schema/isLessThan": return { c: "lt", n: rep.payload.exclusiveMaximum };
      case "effect/schema/isMaxLength": return { c: "maxLen", n: rep.payload.maxLength };
      case "effect/schema/isMinLength": return { c: "minLen", n: rep.payload.minLength };
      case "effect/schema/isPattern":
        return { c: "pattern", source: rep.payload.source, flags: rep.payload.flags };
      default: return null;
    }
  }
  if (check.annotations?.expected === "a non-blank string") {
    const probe = Schema.String.check(check);
    const ok = BLANK_PROBES.every(([s, want]) => Schema.is(probe)(s) === want);
    if (ok) return { c: "nonBlank" };
    const ascii = [["a", true], ["", false], [" \t\r\n\v\f", false], [" ", true], ["　", true]];
    return ascii.every(([s, want]) => Schema.is(probe)(s) === want) ? { c: "nonBlankAscii" } : null;
  }
  return null;
}

const isDateTimeUtc = (ast) => ast._tag === "Declaration" && ast.annotations?.expected === "DateTime.Utc";
const DATE_LINK = Schema.DateTimeUtcFromString.ast.encoding[0].transformation;
// Transformations written inline in the contracts, named by where they live; app/src/schema.rs
// implements each name.
const NAMED = new Map([
  [ModelSelection.ast.encoding[0].transformation, "modelSelection"],
  [ProviderOptionSelections.ast.types[1].encoding[0].transformation, "legacyOptions"],
  [C.OrchestrationV2NotificationSource.ast.types[1].encoding[0].transformation, "subagentSource"],
]);

// `Schema.Literal(a).transform(b)`: a fixed literal swap both ways.
function isLiteralSwap(t, ast, to) {
  if (ast._tag !== "Literal" || to._tag !== "Literal" || t._tag !== "Transformation") return false;
  try {
    const run = (g, v) => (g._tag === "Transform" ? g.transform(v) : runGetter(g, Option.some(v)).value);
    return run(t.decode, to.literal) === ast.literal && run(t.encode, ast.literal) === to.literal;
  } catch {
    return false;
  }
}

function describe(ast, path) {
  if (ids.has(ast)) return ids.get(ast);
  const id = nodes.length;
  ids.set(ast, id);
  nodes.push(null);
  nodes[id] = build(ast, path);
  return id;
}

function mark(path, why) {
  if (!opaque.has(why)) opaque.set(why, path);
  return { t: "opaque", why };
}

function build(ast, path) {
  const out = withType(ast, path);
  if (ast.context?.isOptional) out.opt = true;
  return out;
}

// `records: Array(Unknown).pipe(decodeTo(ForwardCompatibleArray(ComposerContextRecord)))` with a
// unique-contextId check: app/src/schema.rs decodes each record and drops the ones that fail.
const CONTEXT_RECORDS = OrchestrationMessageContext.fields.records.ast;

function withType(ast, path) {
  if (ast === CONTEXT_RECORDS) {
    const any = pushNode({ t: "any" });
    return {
      tr: "contextRecords",
      element: describe(ComposerContextRecord.ast, path + "<record>"),
      from: pushNode({ t: "arr", of: any, checks: [{ c: "maxLen", n: 200 }] }),
      type: pushNode({ t: "arr", of: any }),
    };
  }
  const links = ast.encoding ?? [];
  if (links.length > 1) return mark(path, `${links.length} links`);
  if (links.length === 1) {
    const { transformation: t, to } = links[0];
    let via;
    if (t === DATE_LINK || (isDateTimeUtc(ast) && to._tag === "String" && t.decode === DATE_LINK.decode)) via = { tr: "date" };
    else if (NAMED.has(t)) via = { tr: NAMED.get(t) };
    else if (isLiteralSwap(t, ast, to)) via = { tr: "swap" };
    else if (t._tag === "Transformation" && isDefaultGetter(t.decode) && t.encode?._tag === "Passthrough")
      via = { tr: "default", value: runGetter(t.decode, Option.none()).value };
    else if (t._tag === "Transformation" && ast._tag === "String" && to._tag === "String" && isTrim(t)) via = { tr: "trim" };
    else if (t._tag === "Transformation" && ast._tag === "String" && to._tag === "String" && isTrim(t, asciiTrim))
      via = { tr: "trimAscii" };
    else if (t._tag === "Middleware") {
      const probe = Schema.make(ast);
      let fallback;
      try {
        const a = Schema.decodeUnknownSync(probe)(5);
        const b = Schema.decodeUnknownSync(probe)({ "\u0000probe": true });
        if (JSON.stringify(a) === JSON.stringify(b)) fallback = { value: a };
      } catch {}
      if (fallback === undefined) return mark(path, "middleware");
      via = { tr: "catch", value: fallback.value };
    } else return mark(path, `transformation ${t.decode?._tag}/${t.encode?._tag}`);
    if (via.tr === "date") return { t: "date", from: describe(to, path + "<") };
    const type = typeOnly(ast, path);
    if (type.t === "opaque") return type;
    return { ...via, from: describe(to, path + "<"), type: pushNode(type) };
  }
  return typeOnly(ast, path);
}

function pushNode(node) {
  nodes.push(node);
  return nodes.length - 1;
}

function typeOnly(ast, path) {
  const checks = [];
  for (const check of ast.checks ?? []) {
    const c = classifyCheck(check);
    // Effect runs checks on a value whose structure decoded; only then must Rust give up.
    if (c === null) {
      const why = `check ${JSON.stringify(check.annotations?.expected ?? null)}`;
      if (!opaque.has(why)) opaque.set(why, path);
      checks.push({ c: "opaque", why });
    } else checks.push(c);
  }
  const node = shape(ast, path);
  if (node.t === "opaque") return node;
  return checks.length === 0 ? node : { ...node, checks };
}

function shape(ast, path) {
  switch (ast._tag) {
    case "String": return { t: "str" };
    case "Number": return { t: "num" };
    case "Boolean": return { t: "bool" };
    case "Null": return { t: "null" };
    case "Undefined": return { t: "undef" };
    case "Unknown": return { t: "any" };
    case "Literal": return { t: "lit", v: ast.literal };
    case "Suspend": return { t: "ref", to: describe(ast.thunk(), path) };
    case "Declaration":
      if (ast.annotations?.expected === "JSON value") return { t: "any" };
      return mark(path, `declaration ${ast.annotations?.expected}`);
    case "Union":
      if (ast.mode !== undefined && ast.mode !== "anyOf") return mark(path, `union ${ast.mode}`);
      return { t: "union", of: ast.types.map((m, i) => describe(m, `${path}|${i}`)) };
    case "Arrays":
      if (ast.elements.length > 0 || ast.rest.length !== 1) return mark(path, "tuple");
      return { t: "arr", of: describe(ast.rest[0], path + "[]") };
    case "Objects": {
      const props = ast.propertySignatures.map((p) => {
        if (typeof p.name !== "string") throw new Error(`symbol key at ${path}`);
        return [p.name, describe(p.type, `${path}.${p.name}`)];
      });
      const index = [];
      for (const s of ast.indexSignatures ?? []) {
        if (s.parameter._tag !== "String") return mark(path, "index key");
        index.push([describe(s.parameter, path + "[k]"), describe(s.type, path + "[v]")]);
      }
      if (index.length > 1) return mark(path, "two index signatures");
      return index.length === 0 ? { t: "obj", props } : { t: "obj", props, keys: index[0][0], values: index[0][1] };
    }
    default:
      return mark(path, `tag ${ast._tag}`);
  }
}

const roots = {};
for (const [key, name] of Object.entries(ROOTS)) {
  const schema = C[`OrchestrationV2${name}`];
  if (schema === undefined) throw new Error(`missing schema ${name}`);
  roots[key] = describe(schema.ast, name);
}
// Wire schemas outside orchestration V2 (app/src/lifecycle.rs).
roots.serverLifecycleEvent = describe(ServerLifecycleStreamEvent.ast, "ServerLifecycleStreamEvent");

const out = resolve(import.meta.dirname, "../app/schemas/orchestration_v2.json");
writeFileSync(out, `${JSON.stringify({ roots, nodes })}\n`);
console.log(`${nodes.length} nodes -> ${out}`);
for (const [why, path] of opaque) console.log(`opaque: ${why} (first at ${path})`);
