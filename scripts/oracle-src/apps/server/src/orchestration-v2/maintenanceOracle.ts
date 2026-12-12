// rust-anything scaffold (rust/scripts/check-maintenance.mjs): runs the original
// ProjectionMaintenance on a database file, so app/src/maintenance.rs can be compared on a copy.
// Delete at cut-over.
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";

const layer = (dbPath: string) =>
  ProjectionMaintenance.layer.pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(NodeServices.layer),
  );

/** Opens (and so migrates) the database; with `purge` runs the purge of that thread, else the sweep inside pruneEventStore. */
export async function run(dbPath: string, purge?: string) {
  const program = Effect.gen(function* () {
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    if (purge === "migrate") return 0;
    if (purge === "@prune") return yield* maintenance.pruneEventStore();
    if (purge !== undefined) return yield* maintenance.purgeDeletedThread(ThreadId.make(purge));
    return (yield* maintenance.pruneEventStore()).purgedRowCount;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
