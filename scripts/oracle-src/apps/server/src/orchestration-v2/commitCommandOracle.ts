// rust-anything scaffold (rust/scripts/check-commit-command.mjs): the original EventSink.commitCommand
// over a database file, so app/src/commit_command.rs can be compared. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { CommandId, OrchestrationV2DomainEventJson, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as RuntimeLayer from "./runtimeLayer.ts";

const layer = (dbPath: string) =>
  RuntimeLayer.layerEventSink.pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

const decodeEvent = Schema.decodeUnknownSync(OrchestrationV2DomainEventJson);

/** Opens (so migrates) the database, then commits each step with `commitCommand`; returns the receipts and sequences. */
export async function run(dbPath: string, steps: ReadonlyArray<any>) {
  const program = Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const out: Array<unknown> = [];
    for (const step of steps) {
      const exit = yield* Effect.exit(sink.commitCommand({
        commandId: CommandId.make(step.commandId),
        threadId: ThreadId.make(step.threadId),
        commandType: step.commandType,
        acceptedAt: DateTime.makeUnsafe(step.acceptedAt) as DateTime.Utc,
        events: step.events.map((event: unknown) => decodeEvent(event)),
        effects: step.effects.map((e: any) => (e.availableAt === undefined ? e : { ...e, availableAt: DateTime.makeUnsafe(e.availableAt) })),
        ...(step.cancel === undefined ? {} : { cancelUnsettledEffects: step.cancel }),
      }));
      if (exit._tag === "Failure") {
        out.push({ error: true, cause: String(exit.cause).slice(0, 1500) });
        continue;
      }
      const result = exit.value;
      out.push({
        receipt: JSON.parse(JSON.stringify(result.receipt)),
        sequences: result.storedEvents.map((stored) => stored.sequence),
        committed: result.committed,
        cancelled: result.cancelledEffectCount,
      });
    }
    return out;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
