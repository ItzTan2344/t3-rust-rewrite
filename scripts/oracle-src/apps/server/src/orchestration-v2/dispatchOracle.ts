// rust-anything scaffold (rust/scripts/check-dispatch.mjs): the original Orchestrator.dispatch over a
// database file (the replay test harness, no effect worker), so app/src/dispatch.rs can be compared.
// Delete at cut-over.
import {
  CommandId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
export const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for thread flags"),
} as ProviderAdapter.ProviderAdapterV2["Service"];

const layer = (dbPath: string) =>
  ProviderReplayHarness.layerWithRegistry({ name: "dispatch-check" }, ProviderAdapterRegistry.layerFromAdapters([adapter]), {
    databaseLayer: SqlitePersistence.layerFromPath(dbPath),
    runEffectWorker: false,
  });

const brand = (command: any) => ({
  ...command,
  commandId: CommandId.make(command.commandId),
  ...(command.threadId === undefined ? {} : { threadId: ThreadId.make(command.threadId) }),
  ...(command.projectId === undefined ? {} : { projectId: ProjectId.make(command.projectId) }),
  // Decoded commands carry DateTimeUtc here, not the wire string.
  ...(command.settledAt === undefined ? {} : { settledAt: DateTime.makeUnsafe(command.settledAt) }),
});

/** Dispatches each command in order (a `limit` field becomes the caller's DispatchModeLimit); returns what each answered. */
export async function run(dbPath: string, commands: ReadonlyArray<any>) {
  const program = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const out: Array<unknown> = [];
    for (const command of commands) {
      const { limit, ...plain } = command;
      const dispatch = orchestrator.dispatch(brand(plain));
      const exit = yield* Effect.exit(limit === undefined ? dispatch : dispatch.pipe(Effect.provideService(DispatchModeLimit, limit)));
      if (Exit.isSuccess(exit)) {
        out.push({ ok: { sequence: exit.value.sequence, events: exit.value.storedEvents.length, replayed: exit.value.replayed === true } });
        continue;
      }
      const error: any = Cause.findErrorOption(exit.cause).pipe((o) => (o._tag === "Some" ? o.value : undefined));
      const detail = error?.cause ?? error?.detail ?? error?.receiptThreadId ?? (error?.mode && `${error.mode} ${error.runtimeMode}/${error.interactionMode}`) ?? error?.message;
      out.push({ err: error?._tag ?? "defect", detail: typeof detail === "string" ? detail.trim() : String(detail) });
    }
    return out;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
