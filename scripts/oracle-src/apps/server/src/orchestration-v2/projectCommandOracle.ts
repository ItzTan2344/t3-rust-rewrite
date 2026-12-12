// rust-anything scaffold (rust/scripts/check-project-commands.mjs): runs the original
// planProjectCommand so app/src/project_commands.rs can be compared. Delete at cut-over.
import { CommandId, EventId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Result from "effect/Result";

import * as ProjectCommands from "./ProjectCommands.ts";

export function run(cases: ReadonlyArray<any>) {
  return cases.map((c) => {
    const result = ProjectCommands.planProjectCommand({
      command: c.command,
      state: { project: c.project ?? undefined, workspaceOwner: c.owner ?? undefined },
      eventId: EventId.make(c.eventId),
      now: DateTime.makeUnsafe(c.now) as DateTime.Utc,
    });
    void CommandId;
    return Result.isSuccess(result)
      ? { ok: JSON.parse(JSON.stringify(result.success)) }
      : { err: JSON.parse(ProjectCommands.encodeProjectCommandRejection(result.failure)) };
  });
}
