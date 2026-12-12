// rust-anything scaffold (rust/scripts/check-project-service.mjs): the original ProjectService over a
// database file, with the unit test's stand-ins for paths and repository metadata, so
// app/src/project_service.rs can be compared. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { CommandId, ProjectId } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import * as RuntimeLayer from "../orchestration-v2/runtimeLayer.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";

const layerWorkspacePaths = Layer.succeed(WorkspacePaths.WorkspacePaths, {
  normalizeWorkspaceRoot: (workspaceRoot) => Effect.succeed(workspaceRoot.replace(/\/$/, "")),
  resolveRelativePathWithinRoot: ({ workspaceRoot, relativePath }) =>
    Effect.succeed({ absolutePath: `${workspaceRoot}/${relativePath}`, relativePath }),
});
const layerMetadata = Layer.merge(
  Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
    resolve: (workspaceRoot) =>
      Effect.succeed({
        canonicalKey: `github.com/t3tools/${workspaceRoot.split("/").at(-1)}`,
        locator: { source: "git-remote" as const, remoteName: "origin", remoteUrl: "git@github.com:t3tools/x.git" },
        rootPath: workspaceRoot,
      }),
  }),
  Layer.succeed(ProjectFaviconResolver.ProjectFaviconResolver, {
    invalidate: () => Effect.void,
    resolvePath: (workspaceRoot) => Effect.succeed(`${workspaceRoot}/favicon.svg`),
  }),
);
const layer = (dbPath: string) =>
  RuntimeLayer.layerProjectService.pipe(
    Layer.provideMerge(ProjectEnrichmentService.layer),
    Layer.provideMerge(layerWorkspacePaths),
    Layer.provideMerge(layerMetadata),
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "project-service-check-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

/** Runs each `{op, input}` (create, update or delete) in order; returns what each answered. */
export async function run(dbPath: string, steps: ReadonlyArray<any>) {
  const program = Effect.gen(function* () {
    const service = yield* ProjectService.ProjectService;
    const out: Array<unknown> = [];
    for (const { op, input } of steps) {
      const branded = { ...input, commandId: CommandId.make(input.commandId), projectId: ProjectId.make(input.projectId) };
      const exit = yield* Effect.exit(op === "create" ? service.create(branded) : op === "update" ? service.update(branded) : service.delete(branded));
      if (Exit.isSuccess(exit)) {
        out.push({ ok: true });
        continue;
      }
      const error: any = Cause.findErrorOption(exit.cause).pipe((o) => (o._tag === "Some" ? o.value : undefined));
      out.push({
        err: error?._tag ?? "defect",
        projectId: error?.projectId,
        workspaceRoot: error?.workspaceRoot,
        conflictingProjectId: error?.conflictingProjectId,
        detail: error?.detail,
      });
    }
    return out;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
