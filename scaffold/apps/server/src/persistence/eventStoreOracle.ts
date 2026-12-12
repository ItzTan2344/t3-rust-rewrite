// rust-anything scaffold (rust/scripts/check-event-store.mjs): appends events with the original
// OrchestrationEventStore to a fresh database, then runs read queries on it, so
// app/src/event_store.rs can be compared on the same inputs. Delete at cut-over.
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  ApplicationProjectEvent,
  CommandId,
  OrchestrationV2DomainEventJson,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as OrchestrationCommandReceipts from "./OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "./OrchestrationEventStore.ts";
import * as SqlitePersistence from "./Sqlite.ts";

const layer = (dbPath: string) =>
  Layer.merge(OrchestrationEventStore.layer, OrchestrationCommandReceipts.layer).pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(NodeServices.layer),
  );

const decode = Schema.decodeUnknownSync(OrchestrationV2DomainEventJson);
const encode = Schema.encodeSync(OrchestrationV2DomainEventJson);
const decodeProject = Schema.decodeUnknownSync(ApplicationProjectEvent);
const encodeProject = Schema.encodeSync(ApplicationProjectEvent);

export type Batch =
  | { readonly commandId?: string; readonly events: ReadonlyArray<unknown> }
  | { readonly project: unknown };

export type Query =
  | { readonly read: "agent" | "application"; readonly after?: number; readonly through?: number; readonly thread?: string; readonly command?: string; readonly eventType?: string; readonly limit?: number }
  | { readonly scalar: "latestAgent"; readonly thread?: string }
  | { readonly scalar: "latestApplication" | "pruned" }
  | { readonly scalar: "agentStats"; readonly thread: string; readonly after: number; readonly through: number; readonly maxEvents: number }
  | { readonly scalar: "stats"; readonly after: number; readonly through: number };

const wire = (stored: any) =>
  stored.event === undefined
    ? { kind: "project", sequence: stored.sequence, event: encodeProject(stored) }
    : { kind: "thread", sequence: stored.sequence, commandId: stored.commandId, event: encode(stored.event) };

/** Appends each batch (a refused batch is skipped), runs `queries`, returns the rows and answers. */
export type ReceiptOp = { readonly op: "insert" | "upsert"; readonly receipt: any } | { readonly op: "get"; readonly commandId: string };

export async function appendAll(dbPath: string, batches: ReadonlyArray<Batch>, queries: ReadonlyArray<Query> = [], prunedThrough = 0, receiptOps: ReadonlyArray<ReceiptOp> = []) {
  const program = Effect.gen(function* () {
    const store = yield* OrchestrationEventStore.OrchestrationEventStore;
    const sql = yield* SqlClient.SqlClient;
    const accepted: number[] = [];
    for (const [index, batch] of batches.entries()) {
      const result = yield* Effect.result(
        Effect.suspend(() =>
          "project" in batch
            ? store.appendProjectEvent(decodeProject(batch.project) as never)
            : store.appendAgentEvents({
                ...(batch.commandId === undefined ? {} : { commandId: CommandId.make(batch.commandId) }),
                events: batch.events.map((event) => decode(event)),
              }),
        ),
      );
      if (result._tag === "Success") accepted.push(index);
    }
    if (prunedThrough > 0)
      yield* sql`INSERT INTO orchestration_v2_projection_metadata (projection_name, schema_version, last_sequence, updated_at)
        VALUES ('event-log-pruned-through', 1, ${prunedThrough}, '2026-01-01T00:00:00.000Z')`;
    const rows = yield* sql<Record<string, unknown>>`
      SELECT sequence, event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
             command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json,
             application_event_version
      FROM orchestration_events ORDER BY sequence
    `;
    const receipts = yield* OrchestrationCommandReceipts.OrchestrationCommandReceiptRepository;
    const receiptAnswers: unknown[] = [];
    for (const o of receiptOps) {
      if (o.op === "insert") receiptAnswers.push(yield* receipts.insertIfAbsent(o.receipt));
      else if (o.op === "upsert") receiptAnswers.push(yield* receipts.upsert(o.receipt).pipe(Effect.as(null)));
      else receiptAnswers.push(Option.getOrNull(yield* receipts.getByCommandId({ commandId: CommandId.make(o.commandId) })));
    }
    const receiptRows = yield* sql<Record<string, unknown>>`SELECT * FROM orchestration_command_receipts ORDER BY command_id`;
    const answers: unknown[] = [];
    for (const q of queries) {
      if ("read" in q) {
        const input = {
          ...(q.after === undefined ? {} : { afterSequence: q.after }),
          ...(q.through === undefined ? {} : { throughSequence: q.through }),
          ...(q.thread === undefined ? {} : { threadId: ThreadId.make(q.thread) }),
          ...(q.command === undefined ? {} : { commandId: CommandId.make(q.command) }),
          ...(q.eventType === undefined ? {} : { eventType: q.eventType as never }),
          ...(q.limit === undefined ? {} : { limit: q.limit }),
        };
        const stream =
          q.read === "agent"
            ? store.readAgentEvents(input)
            : store.readApplicationEvents({ afterSequence: q.after ?? 0, throughSequence: q.through ?? Number.MAX_SAFE_INTEGER });
        const events = yield* Stream.runCollect(stream);
        answers.push(Array.from(events, wire));
      } else if (q.scalar === "latestAgent") answers.push(yield* store.latestAgentSequence(q.thread === undefined ? undefined : ThreadId.make(q.thread)));
      else if (q.scalar === "latestApplication") answers.push(yield* store.latestApplicationSequence);
      else if (q.scalar === "pruned") answers.push(yield* store.prunedThroughSequence);
      else if (q.scalar === "agentStats")
        answers.push(yield* store.getAgentReplayStats({ threadId: ThreadId.make(q.thread), afterSequence: q.after, throughSequence: q.through, maxEvents: q.maxEvents }));
      else answers.push(yield* store.getReplayStats({ afterSequence: q.after, throughSequence: q.through }));
    }
    return { accepted, rows, answers, receiptAnswers, receiptRows };
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
