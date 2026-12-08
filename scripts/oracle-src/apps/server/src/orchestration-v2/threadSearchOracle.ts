// rust-anything scaffold (rust/scripts/check-thread-search.mjs): seeds a real database through the
// projection store and answers searches with the original ThreadSearch, so the front door's search
// can be compared on the same file. Delete at cut-over.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EventId,
  MessageId,
  OrchestrationV2SearchThreadsResult,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadSearch from "./ThreadSearch.ts";

export interface SeedThread {
  readonly id: string;
  readonly projectId: string;
  readonly title?: string;
  readonly archived?: boolean;
  readonly deleted?: boolean;
  readonly subagentOf?: string;
  readonly sideChatOf?: string;
  readonly workflowStep?: boolean;
  readonly delegated?: boolean;
  readonly departed?: boolean;
  readonly createdBy?: "user" | "agent" | "system";
  /** Merged into the stored payload after creation (opens, pinnedAt, settledOverride, ...). */
  readonly patch?: Record<string, unknown>;
}

export interface SeedMessage {
  readonly threadId: string;
  readonly id: string;
  readonly role: "user" | "assistant" | "system";
  readonly text: string;
  readonly minute: number;
  readonly streaming?: boolean;
  readonly createdBy?: "user" | "agent";
  readonly runId?: string;
  readonly scheduledTaskId?: string;
}

export interface Seed {
  readonly projects: ReadonlyArray<{ readonly id: string; readonly deleted?: boolean }>;
  readonly threads: ReadonlyArray<SeedThread>;
  readonly messages: ReadonlyArray<SeedMessage>;
  readonly runs: ReadonlyArray<{
    readonly id: string;
    readonly threadId: string;
    readonly status: string;
    readonly startedAt?: string;
  }>;
  readonly turnItems: ReadonlyArray<{
    readonly id: string;
    readonly threadId: string;
    readonly runId: string;
    readonly type: string;
    readonly messageId: string;
    readonly inputIntent?: string;
  }>;
  readonly dropIndex?: boolean;
}

export interface SearchRequest {
  readonly query: string;
  readonly limit?: number;
  readonly projectIds?: ReadonlyArray<string>;
  readonly olderSettledBefore?: string;
  readonly environmentLabel?: string;
  readonly titlesOnly?: boolean;
}

const providerInstanceId = ProviderInstanceId.make("codex");
const at = (minute: number) => DateTime.makeUnsafe(Date.UTC(2026, 8, 27, 0, minute));
const iso = (minute: number) => DateTime.formatIso(at(minute));

const layer = (dbPath: string) =>
  Layer.mergeAll(
    ThreadSearch.layer,
    ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
    ProjectStore.layer,
  ).pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provideMerge(NodeServices.layer),
  );

const projectEvent = (id: string, deleted: boolean) =>
  Effect.flatMap(ProjectStore.ProjectStoreV2, (projects) =>
    Effect.gen(function* () {
      const base = {
        sequence: 0,
        aggregateKind: "project" as const,
        aggregateId: ProjectId.make(id),
        occurredAt: iso(0),
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
      };
      yield* projects.apply({
        ...base,
        eventId: EventId.make(`created:${id}`),
        type: "project.created",
        payload: {
          projectId: ProjectId.make(id),
          title: id,
          workspaceRoot: `/work/${id}`,
          defaultModelSelection: null,
          scripts: [],
          createdAt: iso(0),
          updatedAt: iso(0),
        },
      });
      if (deleted) {
        yield* projects.apply({
          ...base,
          eventId: EventId.make(`deleted:${id}`),
          type: "project.deleted",
          payload: { projectId: ProjectId.make(id), deletedAt: iso(2) },
        });
      }
    }),
  );

const threadEvent = (seed: SeedThread): OrchestrationV2DomainEvent => {
  const threadId = ThreadId.make(seed.id);
  const lineage = seed.subagentOf
    ? {
        parentThreadId: ThreadId.make(seed.subagentOf),
        relationshipToParent: "subagent" as const,
        rootThreadId: ThreadId.make(seed.subagentOf),
      }
    : seed.sideChatOf
      ? {
          parentThreadId: ThreadId.make(seed.sideChatOf),
          relationshipToParent: "fork" as const,
          rootThreadId: ThreadId.make(seed.sideChatOf),
          sideChat: true,
        }
      : {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: threadId,
          ...(seed.workflowStep ? { workflowStep: true } : {}),
        };
  return {
    id: EventId.make(`created:${seed.id}`),
    type: "thread.created",
    threadId,
    providerInstanceId,
    occurredAt: at(0),
    payload: {
      createdBy: seed.createdBy ?? "user",
      creationSource: seed.createdBy === "agent" ? "mcp" : "web",
      id: threadId,
      projectId: ProjectId.make(seed.projectId),
      title: seed.title ?? seed.id,
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      linkedPullRequest: null,
      branchPullRequest: null,
      activeProviderThreadId: null,
      ...(seed.delegated
        ? {
            delegatedFrom: {
              environmentId: "env-source",
              threadId: ThreadId.make(`origin:${seed.id}`),
              title: "Delegated",
            },
          }
        : {}),
      ...(seed.departed
        ? {
            handoff: {
              handoffId: "handoff-1",
              state: "departed",
              environmentId: "env-target",
              label: "Target",
              threadId: ThreadId.make(`moved:${seed.id}`),
            },
          }
        : {}),
      lineage,
      forkedFrom: null,
      createdAt: at(0),
      updatedAt: at(0),
      archivedAt: seed.archived ? at(1) : null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: seed.deleted ? at(1) : null,
    },
  } as unknown as OrchestrationV2DomainEvent;
};

const messageEvent = (seed: SeedMessage): OrchestrationV2DomainEvent =>
  ({
    id: EventId.make(`message:${seed.id}:${seed.minute}`),
    type: "message.updated",
    threadId: ThreadId.make(seed.threadId),
    providerInstanceId,
    occurredAt: at(seed.minute),
    payload: {
      createdBy: seed.createdBy ?? (seed.role === "user" ? "user" : "agent"),
      creationSource: seed.role === "user" ? "web" : "provider",
      ...(seed.scheduledTaskId === undefined
        ? {}
        : { scheduledTaskId: ScheduledTaskId.make(seed.scheduledTaskId) }),
      id: MessageId.make(seed.id),
      threadId: ThreadId.make(seed.threadId),
      runId: seed.runId === undefined ? null : RunId.make(seed.runId),
      nodeId: null,
      role: seed.role,
      text: seed.text,
      attachments: [],
      streaming: seed.streaming ?? false,
      createdAt: at(seed.minute),
      updatedAt: at(seed.minute),
    },
  }) as unknown as OrchestrationV2DomainEvent;

export async function seed(dbPath: string, data: Seed): Promise<void> {
  const program = Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    for (const project of data.projects) yield* projectEvent(project.id, project.deleted === true);
    for (const thread of data.threads) {
      yield* projections.apply(threadEvent(thread));
      if (thread.patch !== undefined) {
        yield* sql`
          UPDATE orchestration_v2_projection_threads
          SET payload_json = json_patch(payload_json, ${JSON.stringify(thread.patch)})
          WHERE thread_id = ${thread.id}
        `;
      }
    }
    for (const [ordinal, run] of data.runs.entries()) {
      yield* sql`
        INSERT INTO orchestration_v2_projection_runs
          (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
        VALUES (${run.id}, ${run.threadId}, ${ordinal + 1}, 'codex', ${run.status}, ${iso(0)},
          ${JSON.stringify(run.startedAt === undefined ? {} : { startedAt: run.startedAt })})
      `;
    }
    for (const [ordinal, item] of data.turnItems.entries()) {
      yield* sql`
        INSERT INTO orchestration_v2_projection_turn_items
          (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
        VALUES (${item.id}, ${item.threadId}, ${item.runId}, ${ordinal + 1}, ${item.type}, 'completed', ${iso(0)},
          ${JSON.stringify({ messageId: item.messageId, ...(item.inputIntent ? { inputIntent: item.inputIntent } : {}) })})
      `;
    }
    for (const message of data.messages) yield* projections.apply(messageEvent(message));
    if (data.dropIndex) yield* sql`DROP TABLE IF EXISTS orchestration_v2_message_search`;
  });
  await Effect.runPromise(program.pipe(Effect.provide(layer(dbPath))));
}

const encodeResult = Schema.encodeUnknownSync(OrchestrationV2SearchThreadsResult);

/** Each request's wire result (or the failure's tag), with the `now` the ranking read. */
export async function searchAll(
  dbPath: string,
  requests: ReadonlyArray<SearchRequest>,
): Promise<Array<{ readonly now: number; readonly result?: unknown; readonly error?: string }>> {
  const program = Effect.gen(function* () {
    const search = yield* ThreadSearch.ThreadSearch;
    const sql = yield* SqlClient.SqlClient;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    // OrchestrationEventStore.latestApplicationSequence.
    const latestSequence = sql<{ readonly sequence: number | null }>`
      SELECT MAX(sequence) AS sequence
      FROM orchestration_events INDEXED BY idx_orchestration_events_application_high_water
      WHERE aggregate_kind = 'project'
        OR (application_event_version = 2 AND aggregate_kind = 'thread')
    `.pipe(Effect.map((rows) => rows[0]?.sequence ?? 0));
    const out: Array<{ now: number; result?: unknown; error?: string }> = [];
    for (const request of requests) {
      const now = Date.now();
      // As ws.ts answers orchestration.searchThreads.
      const result = yield* Effect.result(
        ThreadSearch.searchThreadsWithOlderSettledRows({
          request: {
            ...request,
            ...(request.projectIds === undefined
              ? {}
              : { projectIds: request.projectIds.map((id) => ProjectId.make(id)) }),
          } as never,
          search: search.search,
          searchOlderSettled: search.searchOlderSettled,
          sql,
          readThreads: (threadIds) =>
            projections.readShellSnapshot({ location: "active", threadIds }),
          latestSequence,
        }),
      );
      out.push(
        result._tag === "Success"
          ? { now, result: encodeResult(result.success) }
          : { now, error: String(result.failure) },
      );
    }
    return out;
  });
  return Effect.runPromise(program.pipe(Effect.provide(layer(dbPath))));
}
