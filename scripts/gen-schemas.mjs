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
  ServerSettings,
  ApplicationProjectEvent,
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
  command: "Command",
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
      case "effect/schema/isBetween": {
        const { minimum, maximum, exclusiveMinimum, exclusiveMaximum } = rep.payload;
        return [
          exclusiveMinimum ? { c: "gt", n: minimum } : { c: "gte", n: minimum },
          exclusiveMaximum ? { c: "lt", n: maximum } : { c: "lte", n: maximum },
        ];
      }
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

// Behaviour probes for two bespoke settings transforms (named in app/src/schema.rs).
const getterOf = (g) => (v) => (g._tag === "Transform" ? g.transform(v) : runGetter(g, Option.some(v)).value);
function isStringsOnly(t) {
  if (t._tag !== "Transformation" || !["Transform", "TransformEffect"].includes(t.decode?._tag)) return false;
  try {
    const dec = getterOf(t.decode), enc = getterOf(t.encode);
    const input = [1, "a", null, "b", {}, ""];
    return JSON.stringify(dec(input)) === '["a","b",""]' && JSON.stringify(enc(["x", "y"])) === '["x","y"]';
  } catch {
    return false;
  }
}
// `Schema.DurationFromMillis`: a whole number of milliseconds both ways (Rust leaves the rest, such as
// fractions, NaN and Infinity, to the original).
function isDurationMillis(t) {
  if (t._tag !== "Transformation") return false;
  try {
    const dec = getterOf(t.decode), enc = getterOf(t.encode);
    return enc(dec(5)) === 5 && enc(dec(0)) === 0 && enc(dec(86400000)) === 86400000;
  } catch {
    return false;
  }
}
function isLegacyWritingStyle(t) {
  if (t._tag !== "Transformation") return false;
  try {
    const dec = getterOf(t.decode), enc = getterOf(t.encode);
    return (
      JSON.stringify(dec("x")) === '{"mode":"custom","customInstructions":"x","followChangeRequestTemplates":true}' &&
      JSON.stringify(dec("")) === '{"mode":"repo_conventions","customInstructions":"","followChangeRequestTemplates":true}' &&
      enc({ mode: "custom", customInstructions: "y", followChangeRequestTemplates: false }) === "y"
    );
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
  // An inner transform, then `withDecodingDefault(...)` for a missing key.
  if (links.length === 2) {
    const [inner, outer] = links;
    const t = inner.transformation;
    const innerVia =
      t._tag === "Transformation" && ast._tag === "String" && inner.to._tag === "String" && isTrim(t)
        ? { tr: "trim" }
        : isStringsOnly(t)
          ? { tr: "stringsOnly" }
          : isDurationMillis(t)
            ? { tr: "durationMillis" }
            : NAMED.has(t)
              ? { tr: NAMED.get(t) }
              : null;
    const dflt = outer.transformation._tag === "Transformation" && isDefaultGetter(outer.transformation.decode) && outer.transformation.encode?._tag === "Passthrough";
    // An inner transform it cannot name: only a present key reaches it, a missing key takes the default.
    if (!innerVia && dflt) {
      const inside = pushNode(mark(path, `transformation ${t.decode?._tag}/${t.encode?._tag} under a default`));
      return { tr: "default", value: runGetter(outer.transformation.decode, Option.none()).value, from: describe(outer.to, path + "<"), type: inside };
    }
    if (innerVia && dflt) {
      const type = innerVia.tr === "durationMillis" ? { t: "any" } : typeOnly(ast, path);
      if (type.t === "opaque") return type;
      const inside = pushNode({ ...innerVia, from: describe(inner.to, path + "<"), type: pushNode(type) });
      let value = runGetter(outer.transformation.decode, Option.none()).value;
      // The default of a duration field is a Duration; the JSON side holds its milliseconds.
      if (innerVia.tr === "durationMillis") value = value?._tag === "Millis" ? value.millis : value?._tag === "Nanos" ? Number(value.nanos) / 1e6 : value;
      return { tr: "default", value, from: describe(outer.to, path + "<"), type: inside };
    }
  }
  if (links.length > 1) return mark(path, `${links.length} links`);
  if (links.length === 1) {
    const { transformation: t, to } = links[0];
    let via;
    if (t === DATE_LINK || (isDateTimeUtc(ast) && to._tag === "String" && t.decode === DATE_LINK.decode)) via = { tr: "date" };
    else if (NAMED.has(t)) via = { tr: NAMED.get(t) };
    else if (isLiteralSwap(t, ast, to)) via = { tr: "swap" };
    else if (isLegacyWritingStyle(t)) via = { tr: "legacyWritingStyle" };
    else if (isStringsOnly(t)) via = { tr: "stringsOnly" };
    else if (isDurationMillis(t)) via = { tr: "durationMillis" };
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
    } else {
      // A transform that turns an absent key into a value (OmittedWhenNull): the absent case is a
      // default, a present key reaches the original.
      let absent;
      try {
        const out = t._tag === "Transformation" && String(t.decode?._tag).startsWith("TransformOptional") ? runGetter(t.decode, Option.none()) : undefined;
        if (out !== undefined && Option.isSome(out)) absent = { value: out.value };
      } catch {}
      if (absent === undefined) return mark(path, `transformation ${t.decode?._tag}/${t.encode?._tag}`);
      const inside = pushNode(mark(path, "present key under an absent-key default"));
      // OmittedWhenNull: a null encodes as an absent key.
      let omitNull = false;
      try {
        omitNull = Option.isNone(runGetter(t.encode, Option.some(null)));
      } catch {}
      return { tr: omitNull ? "defaultOmitNull" : "default", value: absent.value, from: describe(to, path + "<"), type: inside };
    }
    if (via.tr === "date") return { t: "date", from: describe(to, path + "<") };
    // A Duration is a declaration to the generator; its JSON side is a number.
    const type = via.tr === "durationMillis" ? { t: "any" } : typeOnly(ast, path);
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
      // Whether the check accepts the empty array or object, which is all a default or an untouched
      // setting holds; Rust lets those through and sends every other value to the original.
      let emptyOk = false;
      try {
        const empty = ast._tag === "Arrays" ? [] : ast._tag === "Objects" ? {} : undefined;
        emptyOk = empty !== undefined && check.run(empty, ast, {}) === undefined;
      } catch {}
      checks.push(emptyOk ? { c: "opaque", why, emptyOk } : { c: "opaque", why });
    } else checks.push(...[c].flat());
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
roots.serverSettings = describe(ServerSettings.ast, "ServerSettings");
roots.projectEvent = describe(ApplicationProjectEvent.ast, "ApplicationProjectEvent");

const out = resolve(import.meta.dirname, "../app/schemas/orchestration_v2.json");
writeFileSync(out, `${JSON.stringify({ roots, nodes })}\n`);
console.log(`${nodes.length} nodes -> ${out}`);
for (const [why, path] of opaque) console.log(`opaque: ${why} (first at ${path})`);
