// rust-anything scaffold (rust/scripts/check-project-commit.mjs): ProjectService.commit's read, plan
// and commit steps (without its locks) on the original EventSink, ProjectStore and receipt store,
// over a database file, so app/src/project_commit.rs can be compared. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { CommandId, EventId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectCommands from "./ProjectCommands.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as RuntimeLayer from "./runtimeLayer.ts";

const layer = (dbPath: string) =>
  Layer.mergeAll(RuntimeLayer.layerEventSink, ProjectStore.layer).pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

/** Opens (so migrates) the database, then commits each step; returns the receipts. */
export async function run(dbPath: string, steps: ReadonlyArray<any>) {
  const program = Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projects = yield* ProjectStore.ProjectStoreV2;
    const receipts: Array<unknown> = [];
    for (const step of steps) {
      if (step.threadReceipt) {
        // A thread command's receipt, so a project command can reuse its id.
        const { commandId, threadId, commandType } = step.threadReceipt;
        yield* sink.commitRejectedCommand({ commandId: CommandId.make(commandId), threadId: ThreadId.make(threadId), commandType, rejectedAt: DateTime.makeUnsafe(step.now) as DateTime.Utc, error: "x" });
        receipts.push({ setup: true });
        continue;
      }
      const command = step.command;
      const projectId = ProjectId.make(command.projectId);
      const project = Option.getOrUndefined(yield* projects.get(projectId, { includeDeleted: true }));
      const workspaceOwner =
        command.type === "project.delete" || command.workspaceRoot === undefined
          ? undefined
          : Option.getOrUndefined(yield* projects.findActiveByWorkspaceRoot(command.workspaceRoot));
      const now = DateTime.makeUnsafe(step.now) as DateTime.Utc;
      const planned = ProjectCommands.planProjectCommand({ command, state: { project, workspaceOwner }, eventId: EventId.make(step.eventId), now });
      const base = { commandId: CommandId.make(command.commandId), projectId, commandType: command.type };
      const exit = yield* Effect.exit(
        Result.isSuccess(planned)
          ? sink.commitProjectCommand({ ...base, acceptedAt: now, event: planned.success }).pipe(Effect.map((r) => r.receipt))
          : sink.commitRejectedProjectCommand({ ...base, rejectedAt: now, error: ProjectCommands.encodeProjectCommandRejection(planned.failure) }),
      );
      receipts.push(Exit.isSuccess(exit) ? JSON.parse(JSON.stringify(exit.value)) : { error: true });
    }
    return receipts;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
