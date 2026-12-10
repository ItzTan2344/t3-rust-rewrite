// rust-anything scaffold (rust/scripts/check-thread-projection.mjs): answers getThreadProjection with
// the original read, wire projection and bounding, on a copy of a database, so the front door's
// answer can be compared on the same file. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadStreamItem,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  buildBoundedThreadProjection,
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "./threadHistoryPaging.ts";
import { buildBoundedThreadStreamSnapshot } from "./ThreadStream.ts";
import { projectThreadProjectionForWire } from "./WireProjection.ts";

const layer = (dbPath: string) =>
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(NodeServices.layer),
  );

// The RPC server encodes every value with `Schema.toCodecJson` (RpcServer `codecFor`).
const encode = Schema.encodeUnknownSync(Schema.toCodecJson(OrchestrationV2ThreadProjection));
const encodeItem = Schema.encodeUnknownSync(Schema.toCodecJson(OrchestrationV2ThreadStreamItem));

/** subscribeThread's snapshot flags (ws.ts snapshotThenLive with acceptBoundedSnapshot). */
export type SnapshotFlags = {
  readonly deferWork: boolean;
  readonly compactTurnItems: boolean;
  readonly dedupeBodies: boolean;
  readonly compactIds: boolean;
};

/** Each thread's wire answer (or the failure), for every thread id in the database. */
export async function projectAll(
  dbPath: string,
  limit: number,
  flags?: SnapshotFlags,
): Promise<Array<{ readonly threadId: string; readonly result?: unknown; readonly error?: string }>> {
  const program = Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const ids = yield* sql<{ readonly thread_id: string }>`
      SELECT thread_id FROM orchestration_v2_projection_threads ORDER BY updated_at DESC LIMIT ${limit}
    `;
    const out: Array<{ threadId: string; result?: unknown; error?: string }> = [];
    for (const { thread_id } of ids) {
      const result = yield* Effect.result(
        flags !== undefined
          ? store
              .getThreadSnapshotWindow(ThreadId.make(thread_id), {
                rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
                deferWork: flags.deferWork,
                userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
              })
              .pipe(
                Effect.map((snapshot) =>
                  encodeItem(
                    buildBoundedThreadStreamSnapshot({
                      ...snapshot,
                      compactTurnItems: flags.compactTurnItems,
                      dedupeBodies: flags.dedupeBodies,
                      compactIds: flags.compactIds,
                    }),
                  ),
                ),
              )
          : store.getThreadSnapshotWindow(ThreadId.make(thread_id), { rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT }).pipe(
          Effect.map((snapshot) =>
            encode(
              buildBoundedThreadProjection({
                projection: projectThreadProjectionForWire(snapshot.projection),
                snapshotSequence: snapshot.snapshotSequence,
              }).projection,
            ),
          ),
        ),
      );
      out.push(
        result._tag === "Success"
          ? { threadId: thread_id, result: result.success }
          : { threadId: thread_id, error: String(result.failure) },
      );
    }
    return out;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath))));
}
