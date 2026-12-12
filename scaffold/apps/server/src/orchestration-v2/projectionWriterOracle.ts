// rust-anything scaffold (rust/scripts/check-projection-writer.mjs): applies domain events with the
// original ProjectionStore to a fresh database and dumps the tables it writes, so
// app/src/projection_writer.rs can be compared on the same inputs. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { OrchestrationV2DomainEventJson } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const decode = Schema.decodeUnknownSync(OrchestrationV2DomainEventJson);

const layer = (dbPath: string) =>
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layer),
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(NodeServices.layer),
  );

export const TABLES: Record<string, string> = {
  threads: "SELECT * FROM orchestration_v2_projection_threads ORDER BY thread_id",
  runs: "SELECT * FROM orchestration_v2_projection_runs ORDER BY run_id",
  attempts: "SELECT * FROM orchestration_v2_projection_run_attempts ORDER BY attempt_id",
  nodes: "SELECT * FROM orchestration_v2_projection_nodes ORDER BY node_id",
  subagents: "SELECT * FROM orchestration_v2_projection_subagents ORDER BY subagent_id",
  provider_sessions: "SELECT * FROM orchestration_v2_projection_provider_sessions ORDER BY provider_session_id",
  provider_session_bindings: "SELECT * FROM orchestration_v2_projection_provider_session_bindings ORDER BY provider_session_id, thread_id",
  provider_threads: "SELECT * FROM orchestration_v2_projection_provider_threads ORDER BY provider_thread_id",
  provider_turns: "SELECT * FROM orchestration_v2_projection_provider_turns ORDER BY provider_turn_id",
  runtime_requests: "SELECT * FROM orchestration_v2_projection_runtime_requests ORDER BY runtime_request_id",
  plans: "SELECT * FROM orchestration_v2_projection_plans ORDER BY plan_id",
  checkpoint_scopes: "SELECT * FROM orchestration_v2_projection_checkpoint_scopes ORDER BY scope_id",
  checkpoints: "SELECT * FROM orchestration_v2_projection_checkpoints ORDER BY checkpoint_id",
  context_handoffs: "SELECT * FROM orchestration_v2_projection_context_handoffs ORDER BY context_handoff_id",
  context_transfers: "SELECT * FROM orchestration_v2_projection_context_transfers ORDER BY context_transfer_id",
  messages: "SELECT * FROM orchestration_v2_projection_messages ORDER BY message_id",
  items: "SELECT * FROM orchestration_v2_projection_turn_items ORDER BY turn_item_id",
  settle: "SELECT * FROM pending_settle_scripts ORDER BY thread_id",
};

/** Applies each event (a refused one is recorded and skipped) and returns what each table holds. */
export async function applyAll(dbPath: string, events: ReadonlyArray<unknown>) {
  const program = Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const dump = Effect.gen(function* () {
      const tables: Record<string, unknown[]> = {};
      for (const [name, query] of Object.entries(TABLES)) tables[name] = [...(yield* sql.unsafe<Record<string, unknown>>(query))];
      return tables;
    });
    const accepted: number[] = [];
    // The tables after each accepted event, so a wrong intermediate state shows.
    const steps: Record<string, unknown[]>[] = [];
    for (const [index, event] of events.entries()) {
      const result = yield* Effect.result(Effect.suspend(() => store.apply(decode(event))));
      if (result._tag === "Success") {
        accepted.push(index);
        steps.push(yield* dump);
      }
    }
    return { accepted, steps, tables: yield* dump };
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath)), Effect.scoped));
}
